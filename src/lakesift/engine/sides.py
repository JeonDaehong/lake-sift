"""One side of a comparison: where the rows live, how to query them, and what it cost.

A *pass* is a group of queries that must see one point in time. With ``snapshot=True`` every query
of a pass runs in one snapshot transaction (DuckDB MVCC transaction, Postgres ``REPEATABLE READ
READ ONLY``), so the bucket scan and the row fetch agree. A recheck opens a new pass, i.e. a fresh
snapshot. Two different systems are never at the same point in time; that is what recheck is for.
"""

from __future__ import annotations

import contextlib
import re
from dataclasses import dataclass
from typing import Any, Sequence

from .dialects import Dialect, DuckDBDialect, PostgresDialect


class SideError(RuntimeError):
    pass


@dataclass
class SideMetrics:
    queries: int = 0
    scans: int = 0  # full reads of the source (each bucket scan / bucket fetch is one)
    rows_fetched: int = 0
    scan_bytes_estimate: int | None = None  # bytes one full scan reads, if the engine says

    @property
    def bytes_scanned_estimate(self) -> int | None:
        if self.scan_bytes_estimate is None:
            return None
        return self.scans * self.scan_bytes_estimate

    def to_dict(self) -> dict[str, Any]:
        return {
            "queries": self.queries,
            "scans": self.scans,
            "rows_fetched": self.rows_fetched,
            "bytes_per_scan_estimate": self.scan_bytes_estimate,
            "bytes_scanned_estimate": self.bytes_scanned_estimate,
        }


class Side:
    dialect: Dialect
    label: str
    snapshot: bool
    supports_compare = True  # engine.compare() may fetch rows here (lakesift.diff always may)
    live: bool  # may change while we compare (a database table); triggers recheck by default

    def __init__(self) -> None:
        self.metrics = SideMetrics()

    # subclass API
    def columns(self) -> list[tuple[str, str]]:
        raise NotImplementedError

    def source_sql(self) -> str:
        raise NotImplementedError

    def estimate_rows(self) -> int:
        raise NotImplementedError

    def memory_limit(self) -> int | None:
        """Bytes the engine may use for a query, None when it does not say."""
        return None

    def begin_pass(self) -> None:
        raise NotImplementedError

    def end_pass(self) -> None:
        raise NotImplementedError

    # The duplicate-key check runs as a query of its own (:meth:`count_duplicates`) instead of
    # inside the bucket scan.
    separate_key_check = False

    def count_duplicates(self, sql: str) -> int:
        """The one number ``sql`` (:meth:`_SideSQL.exact_duplicates_sql`) returns."""
        return int(self.run(sql, scan=True)[0][0])

    def unique_index(self, columns: Sequence[str]) -> tuple[str, int] | None:
        """(name, table oid) of an index that keeps ``columns`` unique in the current pass's
        snapshot; None when there is none or that is not certain."""
        return None

    def confirm(self) -> None:
        """After the last read of a pass: SideError when what the reads relied on no longer
        holds. Nothing to do where a transaction and a lock guarantee it."""

    def count_rows(self) -> int:
        """``count(*)`` of the table in the current pass."""
        raise NotImplementedError

    def run(self, sql: str, params: Sequence[Any] = (), *, scan: bool) -> list[tuple]:
        rows = self._execute(sql, params)
        self.metrics.queries += 1
        if scan:
            self.metrics.scans += 1
        self.metrics.rows_fetched += len(rows)
        return rows

    def _execute(self, sql: str, params: Sequence[Any]) -> list[tuple]:
        raise NotImplementedError

    def stream(self, sql: str, *, batch_rows: int = 50_000, scan: bool = True):
        """Yield the result in lists of at most ``batch_rows`` rows (bounded client memory)."""
        self.metrics.queries += 1
        if scan:
            self.metrics.scans += 1
        for batch in self._stream(sql, batch_rows):
            self.metrics.rows_fetched += len(batch)
            yield batch

    def _stream(self, sql: str, batch_rows: int):
        yield self._execute(sql, ())

    def close(self) -> None:
        pass


class DuckDBSide(Side):
    """A table, view or table function (``read_parquet(...)``) in a DuckDB database.

    ``source`` is a table name (quoted for you) unless ``source_is_sql=True``, in which case it is
    used verbatim as a FROM item (e.g. ``read_parquet('x/*.parquet')``) and must be trusted.
    Files read by a table function are not covered by a DuckDB snapshot; pass ``live=True`` if
    something may rewrite them during the comparison.
    """

    def __init__(self, con, source: str, *, source_is_sql: bool = False, snapshot: bool = True,
                 live: bool | None = None, label: str | None = None) -> None:
        super().__init__()
        self.dialect = DuckDBDialect()
        self._con = con
        self._cur = None
        self._from = source if source_is_sql else self.dialect.quote(source)
        self.snapshot = snapshot
        self.live = (not source_is_sql) if live is None else live
        self.label = label or source

    def source_sql(self) -> str:
        return self._from

    def columns(self) -> list[tuple[str, str]]:
        cur = self._con.cursor()
        try:
            cur.execute(f"DESCRIBE SELECT * FROM {self._from}")
            return [(r[0], r[1]) for r in cur.fetchall()]
        finally:
            cur.close()

    def estimate_rows(self) -> int:
        self.metrics.queries += 1
        cur = self._con.cursor()
        try:
            return int(cur.execute(f"SELECT count(*) FROM {self._from}").fetchone()[0])
        finally:
            cur.close()

    def memory_limit(self) -> int | None:
        cur = self._con.cursor()
        try:
            text = str(cur.execute("SELECT current_setting('memory_limit')").fetchone()[0])
        finally:
            cur.close()
        m = re.fullmatch(r"([0-9.]+) (bytes|[KMGTP]iB)", text)  # as DuckDB prints it: "1.8 GiB"
        if m is None:
            return None
        return int(float(m.group(1)) * 1024 ** ("bKMGTP".index(m.group(2)[0])))

    def begin_pass(self) -> None:
        self._cur = self._con.cursor()
        self._cur.execute("SET TimeZone = 'UTC'")
        if self.snapshot:
            self._cur.execute("BEGIN TRANSACTION READ ONLY")

    def end_pass(self) -> None:
        if self._cur is None:
            return
        try:
            if self.snapshot:
                self._cur.execute("ROLLBACK")
        finally:
            self._cur.close()
            self._cur = None

    def _execute(self, sql: str, params: Sequence[Any]) -> list[tuple]:
        if self._cur is None:
            raise SideError("query outside a pass")
        return self._cur.execute(sql, list(params)).fetchall()

    def arrow_reader(self, sql: str, batch_rows: int):
        """The result as a pyarrow RecordBatchReader that runs the query as it is read."""
        if self._cur is None:
            raise SideError("query outside a pass")
        self.metrics.queries += 1
        self.metrics.scans += 1
        # Past this buffer the readers of the file wait for the caller. The default (1 or 10 MB)
        # leaves most of them waiting: 10M rows then take 5 times as long to hand over.
        self._cur.execute("SET streaming_buffer_size = '32MB'")
        # sql(), not execute(): DuckDB 2 would hold the whole result before the first batch
        return self._cur.sql(sql).to_arrow_reader(batch_rows)

    @contextlib.contextmanager
    def any_order(self):
        """Let the connection return rows in any order meanwhile (a global setting of DuckDB)."""
        cur = self._con.cursor()
        try:
            name = "preserve_insertion_order"
            before = cur.execute(f"SELECT current_setting('{name}')").fetchone()[0]
            cur.execute(f"SET {name} = false")
            try:
                yield
            finally:
                cur.execute(f"SET {name} = {'true' if before else 'false'}")
        finally:
            cur.close()

    def threads(self) -> int:
        cur = self._con.cursor()
        try:
            return int(cur.execute("SELECT current_setting('threads')").fetchone()[0])
        finally:
            cur.close()

    def _stream(self, sql: str, batch_rows: int):
        if self._cur is None:
            raise SideError("query outside a pass")
        self._cur.execute(sql)
        while True:
            rows = self._cur.fetchmany(batch_rows)
            if not rows:
                return
            yield rows


# -- read-only guard ------------------------------------------------------------------------------

# Every statement lake-sift sends to a database starts with one of these words. Writes are refused
# here, before they reach the server, and again by the server: sessions are READ ONLY and every
# pass is a READ ONLY transaction.
_READ_STATEMENTS = ("SELECT", "SET", "BEGIN", "ROLLBACK", "SHOW")
# Words that never appear outside quotes in the SQL lake-sift generates; a statement holding one
# is refused even when it starts with SELECT (``SELECT ... INTO`` creates a table).
_WRITE_WORDS = frozenset((
    "INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "INTO", "CREATE", "DROP", "ALTER", "TRUNCATE",
    "GRANT", "REVOKE", "COPY", "UNLOAD", "CALL", "DO", "EXECUTE", "PREPARE", "LOCK", "VACUUM",
    "ANALYZE", "COMMIT", "NEXTVAL", "SETVAL", "OPTIMIZE", "REFRESH", "COMMENT", "REINDEX",
    "CLUSTER", "LISTEN", "NOTIFY", "IMPORT", "EXPORT", "LO_IMPORT", "LO_EXPORT", "DBLINK",
))


class WriteRefused(SideError):
    """A statement that is not a plain read was about to be sent to a database."""


def _unquoted_words(sql: str, escapes: str = "") -> list[str]:
    """The words of ``sql`` outside string literals and quoted identifiers, upper-cased.

    ``escapes`` names the quote characters inside which the server reads a backslash as an
    escape; one there is refused (generated SQL has none), since it would move the end of the quote.

    Raises WriteRefused for a statement separator, a comment, a dollar sign or an unterminated
    quote outside quotes: generated SQL has none, so one can only come from a bug or an injected name."""
    words: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'\"`":
            j = i + 1
            while True:
                j = sql.find(c, j)
                if j < 0:
                    raise WriteRefused("refused a statement with an unterminated quote")
                if j + 1 < n and sql[j + 1] == c:  # doubled quote inside the quote
                    j += 2
                    continue
                break
            if c in escapes and "\\" in sql[i:j]:
                raise WriteRefused("refused a statement with a backslash inside quotes")
            i = j + 1
            continue
        if c == ";":
            raise WriteRefused("refused a statement holding more than one statement")
        if c == "$":  # dollar quoting could hide anything; generated SQL quotes every name
            raise WriteRefused("refused a statement holding a dollar sign outside quotes")
        if sql.startswith("--", i) or sql.startswith("/*", i):
            raise WriteRefused("refused a statement holding a comment")
        if c.isalpha() or c == "_":
            j = i
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            words.append(sql[i:j].upper())
            i = j
            continue
        i += 1
    return words


_QIDENT = r'"(?:[^"]|"")+"'
_LOCK_SHARE = re.compile(rf"LOCK TABLE {_QIDENT}(?:\.{_QIDENT})?(?:, {_QIDENT}(?:\.{_QIDENT})?)* "
                         r"IN ACCESS SHARE MODE")


def check_read_only(sql: str, extra: Sequence[str] = (), escapes: str = "") -> str:
    """``sql`` unchanged when it is a read lake-sift may send; WriteRefused otherwise.

    The one exception to "starts with a read word" is ``LOCK TABLE <quoted names> IN ACCESS
    SHARE MODE``, the weakest lock, which only keeps TRUNCATE and ALTER TABLE out while lake-sift
    reads. The message names the offending word only, never the statement (it may hold a table
    name the user did not want in a log). ``extra`` adds first words that only read on one
    server (``DESCRIBE``, ``EXPLAIN``); ``escapes`` is as in :func:`_unquoted_words`."""
    if _LOCK_SHARE.fullmatch(sql):
        _unquoted_words(sql)  # still no separator, comment or stray quote
        return sql
    words = _unquoted_words(sql, escapes)
    if not words or words[0] not in (*_READ_STATEMENTS, *extra):
        raise WriteRefused(f"refused to send a statement starting with {words[0] if words else 'nothing'}")
    bad = sorted(set(words) & _WRITE_WORDS)
    if bad:
        raise WriteRefused(f"refused to send a statement containing {bad[0]}")
    return sql


def _run(cur, sql: str, params=None) -> None:
    cur.execute(check_read_only(sql), params)


def set_utc(cur) -> None:
    """Session time zone UTC; a numeric offset when the server has no time-zone database."""
    try:
        _run(cur, "SET TIME ZONE 'UTC'")
    except WriteRefused:
        raise
    except Exception:
        _run(cur, "SET TIME ZONE INTERVAL '+00:00' HOUR TO MINUTE")


_SNAPSHOT_ID = re.compile(r"^[0-9A-Fa-f]+(-[0-9A-Fa-f]+)+$")


class PostgresSide(Side):
    """A Postgres table or view, read in ``READ ONLY`` transactions with the session in UTC.

    The connection comes from libpq: ``dsn`` (default empty) plus ``connect_kwargs`` (e.g.
    ``service``), and the standard ``PG*`` environment variables, service file and password
    file. lake-sift never reads or prints a password itself.
    """

    def __init__(self, dsn: str = "", table: str = "", *, schema: str = "public",
                 snapshot: bool = True, label: str | None = None, connect_timeout: int = 10,
                 parallel_workers: int | None = None,
                 connect_kwargs: dict[str, Any] | None = None) -> None:
        super().__init__()
        try:
            import psycopg  # noqa: F401
        except ImportError as exc:  # pragma: no cover - depends on the environment
            raise SideError('PostgreSQL needs psycopg: pip install "lake-sift[postgres]"') from exc
        import os

        import psycopg

        if not table:
            raise SideError("no table given")
        self.dialect = PostgresDialect()
        self.snapshot = snapshot
        self.live = True
        self.label = label or f"postgres:{schema}.{table}"
        self._schema, self._table = schema, table
        self._from = f"{self.dialect.quote(schema)}.{self.dialect.quote(table)}"
        kwargs = dict(connect_kwargs or {})
        if "PGCONNECT_TIMEOUT" not in os.environ:
            kwargs.setdefault("connect_timeout", connect_timeout)
        if "PGAPPNAME" not in os.environ:
            kwargs.setdefault("application_name", "lake-sift")
        try:
            self._conn = psycopg.connect(dsn, autocommit=True, **kwargs)
        except psycopg.Error as exc:
            # libpq's message names host, port and user, never the password.
            raise SideError(f"cannot connect to PostgreSQL: {_first_line(exc)}") from None
        self._in_pass = self._one_snapshot = False
        try:
            with self._conn.cursor() as cur:
                # Every statement outside a pass runs read-only too.
                _run(cur, "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                set_utc(cur)
                # The native fingerprint hashes printed values, so printing is pinned: shortest
                # exact floats, hex bytea (in 'escape' a bytea N prints as N, the NULL mark, and a
                # comma as the separator), ISO dates.
                _run(cur, "SET extra_float_digits = 1")
                _run(cur, "SET bytea_output = 'hex'")
                _run(cur, "SET DateStyle = 'ISO, YMD'")
                _run(cur, "SET IntervalStyle = 'postgres'")
                # A row-level security policy would hide rows without an error, and the hidden
                # rows would never be compared. Off, PostgreSQL refuses such a query instead.
                _run(cur, "SET row_security = off")
                if parallel_workers is not None:
                    # Per-session planner setting; lets the bucket scan run as a parallel query.
                    _run(cur, "SELECT set_config('max_parallel_workers_per_gather', %s, false)",
                         (str(int(parallel_workers)),))
                _run(cur, "SELECT current_setting('server_version_num')::int, "
                     "current_setting('server_encoding')")
                version, encoding = cur.fetchone()
        except psycopg.Error as exc:
            self._conn.close()
            raise SideError(f"PostgreSQL session setup failed: {_first_line(exc)}") from None
        if version < 140000:
            self._conn.close()
            raise SideError(f"Postgres 14 or newer is required (server is {version})")
        if encoding.upper() != "UTF8":
            self._conn.close()
            raise SideError(f"Postgres server encoding must be UTF8 (is {encoding})")
        self.metrics.scan_bytes_estimate = self._relation_bytes()

    def server_identity(self) -> tuple:
        """(host, port, database) of the connection: two sides with the same identity can share
        one snapshot."""
        info = self._conn.info
        return (info.host, info.port, info.dbname)

    def _query(self, sql: str, params: Sequence[Any] | None = None, *,
               fetch: bool = True) -> list[tuple]:
        import psycopg

        try:
            with self._conn.cursor() as cur:
                _run(cur, sql, params)
                return cur.fetchall() if fetch else []
        except psycopg.Error as exc:
            raise _pg_error(exc) from None

    def _relation_bytes(self) -> int | None:
        rows = self._query("SELECT pg_relation_size(to_regclass(%s))", (self._from,))
        return int(rows[0][0]) if rows and rows[0][0] is not None else None

    def source_sql(self) -> str:
        return self._from

    def columns(self) -> list[tuple[str, str]]:
        rows = self._query(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
            "WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped "
            "ORDER BY a.attnum",
            (self._from,),
        )
        cols = [(r[0], r[1]) for r in rows]
        if not cols:
            raise SideError(f"table not found, not readable, or without columns: {self.label}")
        return cols

    def estimate_rows(self) -> int:
        self.metrics.queries += 1
        row = self._query("SELECT reltuples FROM pg_class WHERE oid = to_regclass(%s)", (self._from,))
        est = float(row[0][0]) if row else -1
        if est >= 0:
            return int(est)
        # Never analyzed: count, which is a full scan (outside any pass; only sizes the buckets).
        self.metrics.scans += 1
        return int(self._query(f"SELECT count(*) FROM {self._from}")[0][0])

    # Settings every pass depends on; set again inside the transaction (a connection pooler may
    # hand over another session between transactions) and read back before any row is read.
    _PASS_SETTINGS = (("row_security", "off"), ("extra_float_digits", "1"),
                      ("bytea_output", "hex"), ("DateStyle", "ISO, YMD"),
                      ("IntervalStyle", "postgres"))

    def begin_pass(self, snapshot_id: str | None = None, also_lock: Sequence[str] = ()) -> None:
        """Open the pass's transaction. ``snapshot_id`` (from another session's
        :meth:`export_snapshot` on the same server) makes this pass see that session's snapshot.

        The table (and ``also_lock``, quoted names of other tables on this server) is locked in
        ACCESS SHARE mode before the snapshot is taken, so a TRUNCATE or a table-rewriting ALTER
        TABLE cannot commit in between and make the table look empty to the snapshot (the MVCC
        caveat). Then the session settings are read back inside the transaction."""
        with self._conn.cursor() as cur:
            if self.snapshot or snapshot_id:
                _run(cur, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            else:
                _run(cur, "BEGIN READ ONLY")
            self._in_pass = True
            self._one_snapshot = bool(self.snapshot or snapshot_id)
            if snapshot_id:
                if not _SNAPSHOT_ID.match(snapshot_id):
                    raise SideError("unexpected snapshot id from the server")
                _run(cur, f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            for name, value in self._PASS_SETTINGS:
                _run(cur, f"SET LOCAL {name} = '{value}'")
            _run(cur, "SET LOCAL TIME ZONE 'UTC'")
            # Wait for a running ALTER TABLE at most this long, then fail (exit 2).
            _run(cur, "SET LOCAL lock_timeout = '60s'")
            # The bucket scan groups ~B buckets; Postgres often plans a sort of every row (it
            # spilled ~80 MB per worker for 500k wide rows) where a hash aggregate is 2x faster.
            # The pass only runs our own aggregate / filter queries, none of which need a sort.
            _run(cur, "SET LOCAL enable_sort = off")
            # Postgres prices md5()/hashtextextended() like an addition, so it thinks the row
            # expressions are free and skips the parallel partial aggregate. Measured on 1M rows:
            # bucket scan 0.72 -> 0.39 s (native), 1.79 -> 0.96 s (portable).
            _run(cur, "SET LOCAL cpu_operator_cost = 1")
        try:
            self._query(f"LOCK TABLE {', '.join([self._from, *also_lock])} IN ACCESS SHARE MODE",
                        fetch=False)
        except SideError as e:
            raise SideError(f"cannot lock {self.label} for reading: {e}") from None
        # The first query of the transaction: the snapshot is taken here, after the lock.
        names = [n for n, _ in self._PASS_SETTINGS]
        got = self._query("SELECT " + ", ".join(f"current_setting('{n}')" for n in names)
                          + ", current_setting('transaction_read_only'), "
                          "current_setting('transaction_isolation'), "
                          "CAST(EXTRACT(TIMEZONE FROM now()) AS integer)")[0]
        for (name, value), have in zip(self._PASS_SETTINGS, got):
            if have != value:
                raise SideError(f"PostgreSQL did not keep {name} = {value} inside the transaction "
                                f"(it is {have}); connect to the server directly, not through a "
                                "pooler that drops session settings")
        read_only, isolation, utc_offset = got[len(names):]
        if read_only != "on":
            raise SideError("PostgreSQL did not start a read-only transaction")
        if (self.snapshot or snapshot_id) and isolation != "repeatable read":
            raise SideError("PostgreSQL did not start a repeatable read transaction")
        if int(utc_offset) != 0:
            raise SideError("PostgreSQL did not keep the time zone at UTC inside the transaction")

    # In the bucket scan, count(DISTINCT key) makes PostgreSQL sort whole rows in one process
    # (10M rows: 27.6 s). On its own it sorts only the keys, in parallel (1.5 s, and 7.4 s for
    # the scan without it).
    separate_key_check = True

    def count_duplicates(self, sql: str) -> int:
        self._query("SET LOCAL enable_sort = on", fetch=False)  # off for the scan (begin_pass)
        found = super().count_duplicates(sql)
        self._query("SET LOCAL enable_sort = off", fetch=False)
        return found

    # A unique index proves that the keys of a snapshot are unique if
    # - it is seen, valid, in that snapshot: it was complete before the snapshot, so it covers
    #   every row the snapshot sees. Dropping it later changes nothing about those rows;
    # - it is enforced at once (not deferrable), for every row (not partial), on plain columns
    #   that all belong to the key, with the type's own equality (default operator class);
    # - the table's rows are all its own: no view, no partitions, no inheritance children.
    _UNIQUE_INDEX = """
        SELECT c.relname, t.oid::bigint
        FROM pg_index i
        JOIN pg_class t ON t.oid = i.indrelid
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_am m ON m.oid = c.relam
        WHERE t.oid = to_regclass(%s) AND t.relkind = 'r' AND m.amname = 'btree'
          AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhparent = t.oid)
          AND i.indisunique AND i.indisvalid AND i.indisready AND i.indislive AND i.indimmediate
          AND NOT i.indisexclusion AND i.indpred IS NULL AND i.indexprs IS NULL
          AND NOT EXISTS (
            SELECT 1 FROM generate_series(0, i.indnkeyatts - 1) p
            LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = i.indkey[p]
                                     AND a.attnum > 0
            LEFT JOIN pg_opclass o ON o.oid = i.indclass[p]
            WHERE a.attname IS NULL OR a.attname <> ALL(CAST(%s AS text[]))
               OR o.opcdefault IS NOT TRUE)
        ORDER BY i.indnkeyatts, c.relname LIMIT 1"""

    def unique_index(self, columns: Sequence[str]) -> tuple[str, int] | None:
        if not (self._in_pass and self._one_snapshot):
            return None
        rows = self._query(self._UNIQUE_INDEX, (self._from, list(columns)))
        return (str(rows[0][0]), int(rows[0][1])) if rows else None

    def export_snapshot(self) -> str:
        """The id of this pass's snapshot, for another session on the same server."""
        if not self._in_pass:
            raise SideError("no pass to export")
        return str(self._query("SELECT pg_export_snapshot()")[0][0])

    def pass_info(self) -> dict[str, Any]:
        """What the current pass sees: its isolation level and when its snapshot was taken."""
        rows = self._query("SELECT current_setting('transaction_isolation'), "
                           "current_setting('transaction_read_only'), "
                           "CAST(now() AS text)")
        iso, ro, started = rows[0]
        return {"isolation": iso, "read_only": ro == "on", "transaction_start": started}

    def end_pass(self) -> None:
        if self._in_pass:
            self._in_pass = False
            with self._conn.cursor() as cur:
                _run(cur, "ROLLBACK")

    def _execute(self, sql: str, params: Sequence[Any]) -> list[tuple]:
        if not self._in_pass:
            raise SideError("query outside a pass")
        return self._query(sql, list(params) if params else None)

    def _stream(self, sql: str, batch_rows: int):
        if not self._in_pass:
            raise SideError("query outside a pass")
        import psycopg

        # A named (server-side) cursor inside the pass's transaction streams the rows.
        try:
            with self._conn.cursor(name="lakesift_fetch") as cur:
                cur.itersize = batch_rows
                _run(cur, sql)
                while True:
                    rows = cur.fetchmany(batch_rows)
                    if not rows:
                        return
                    yield rows
        except psycopg.Error as exc:
            raise _pg_error(exc) from None

    def close(self) -> None:
        self._conn.close()


def _pg_error(exc: BaseException) -> "SideError":
    """A PostgreSQL error as a SideError, saying what to do for the ones lake-sift provokes."""
    text = _first_line(exc)
    if getattr(exc, "sqlstate", None) == "42501" and "row-level security" in text:
        return SideError("row-level security would hide rows of this table from this role, so "
                         "the comparison would be incomplete; connect as a role with BYPASSRLS "
                         f"or as the table owner (PostgreSQL: {text})")
    return SideError(f"PostgreSQL error: {text}")


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip()
    return text.splitlines()[0] if text else type(exc).__name__
