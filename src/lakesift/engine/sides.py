"""One side of a comparison: where the rows live, how to query them, and what it cost.

A *pass* is a group of queries that must see one point in time. With ``snapshot=True`` every query
of a pass runs in one snapshot transaction (DuckDB MVCC transaction, Postgres ``REPEATABLE READ
READ ONLY``), so the bucket scan and the row fetch agree. A recheck opens a new pass, i.e. a fresh
snapshot. Two different systems are never at the same point in time; that is what recheck is for.
"""

from __future__ import annotations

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

    def begin_pass(self) -> None:
        raise NotImplementedError

    def end_pass(self) -> None:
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

    def _stream(self, sql: str, batch_rows: int):
        if self._cur is None:
            raise SideError("query outside a pass")
        self._cur.execute(sql)
        while True:
            rows = self._cur.fetchmany(batch_rows)
            if not rows:
                return
            yield rows


def set_utc(cur) -> None:
    """Session time zone UTC; a numeric offset when the server has no time-zone database."""
    try:
        cur.execute("SET TIME ZONE 'UTC'")
    except Exception:
        cur.execute("SET TIME ZONE INTERVAL '+00:00' HOUR TO MINUTE")


class PostgresSide(Side):
    """A Postgres table or view, read in ``READ ONLY`` transactions with the session in UTC."""

    def __init__(self, dsn: str, table: str, *, schema: str = "public", snapshot: bool = True,
                 label: str | None = None, connect_timeout: int = 10,
                 parallel_workers: int | None = None) -> None:
        super().__init__()
        try:
            import psycopg  # noqa: F401
        except ImportError as exc:  # pragma: no cover - depends on the environment
            raise SideError("Postgres needs psycopg: pip install 'lake-sift[postgres]'") from exc
        import psycopg

        self.dialect = PostgresDialect()
        self.snapshot = snapshot
        self.live = True
        self.label = label or f"postgres:{schema}.{table}"
        self._schema, self._table = schema, table
        self._from = f"{self.dialect.quote(schema)}.{self.dialect.quote(table)}"
        self._conn = psycopg.connect(dsn, autocommit=True, connect_timeout=connect_timeout)
        self._in_pass = False
        with self._conn.cursor() as cur:
            set_utc(cur)
            # The native fingerprint hashes printed values, so printing is pinned: shortest
            # exact floats, hex bytea (in 'escape' a bytea N prints as N, the NULL mark, and a
            # comma as the separator), ISO dates.
            cur.execute("SET extra_float_digits = 1")
            cur.execute("SET bytea_output = 'hex'")
            cur.execute("SET DateStyle = 'ISO, YMD'")
            if parallel_workers is not None:
                # Per-session planner setting; lets the bucket scan run as a parallel query.
                cur.execute("SELECT set_config('max_parallel_workers_per_gather', %s, false)",
                            (str(int(parallel_workers)),))
            cur.execute("SELECT current_setting('server_version_num')::int, "
                        "current_setting('server_encoding')")
            version, encoding = cur.fetchone()
        if version < 140000:
            raise SideError(f"Postgres 14 or newer is required (server is {version})")
        if encoding.upper() not in ("UTF8", "SQL_ASCII"):
            raise SideError(f"Postgres server encoding must be UTF8 (is {encoding})")
        self.metrics.scan_bytes_estimate = self._relation_bytes()

    def _relation_bytes(self) -> int | None:
        with self._conn.cursor() as cur:
            cur.execute("SELECT pg_relation_size(to_regclass(%s))", (self._from,))
            row = cur.fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def source_sql(self) -> str:
        return self._from

    def columns(self) -> list[tuple[str, str]]:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
                "WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped "
                "ORDER BY a.attnum",
                (self._from,),
            )
            cols = [(r[0], r[1]) for r in cur.fetchall()]
        if not cols:
            raise SideError(f"table not found or has no columns: {self._from}")
        return cols

    def estimate_rows(self) -> int:
        self.metrics.queries += 1
        with self._conn.cursor() as cur:
            cur.execute("SELECT reltuples FROM pg_class WHERE oid = to_regclass(%s)", (self._from,))
            row = cur.fetchone()
        est = float(row[0]) if row else -1
        if est >= 0:
            return int(est)
        # Never analyzed: count, which is a full scan (outside any pass; only sizes the buckets).
        self.metrics.scans += 1
        with self._conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {self._from}")
            return int(cur.fetchone()[0])

    def begin_pass(self) -> None:
        with self._conn.cursor() as cur:
            if self.snapshot:
                cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            else:
                cur.execute("BEGIN READ ONLY")
            # The bucket scan groups ~B buckets; Postgres often plans a sort of every row (it
            # spilled ~80 MB per worker for 500k wide rows) where a hash aggregate is 2x faster.
            # The pass only runs our own aggregate / filter queries, none of which need a sort.
            cur.execute("SET LOCAL enable_sort = off")
            # Postgres prices md5()/hashtextextended() like an addition, so it thinks the row
            # expressions are free and skips the parallel partial aggregate. Measured on 1M rows:
            # bucket scan 0.72 -> 0.39 s (native), 1.79 -> 0.96 s (portable).
            cur.execute("SET LOCAL cpu_operator_cost = 1")
        self._in_pass = True

    def end_pass(self) -> None:
        if self._in_pass:
            self._in_pass = False
            with self._conn.cursor() as cur:
                cur.execute("ROLLBACK")

    def _execute(self, sql: str, params: Sequence[Any]) -> list[tuple]:
        if not self._in_pass:
            raise SideError("query outside a pass")
        with self._conn.cursor() as cur:
            cur.execute(sql, list(params) if params else None)
            return cur.fetchall()

    def _stream(self, sql: str, batch_rows: int):
        if not self._in_pass:
            raise SideError("query outside a pass")
        # A named (server-side) cursor inside the pass's transaction streams the rows.
        with self._conn.cursor(name="lakesift_fetch") as cur:
            cur.itersize = batch_rows
            cur.execute(sql)
            while True:
                rows = cur.fetchmany(batch_rows)
                if not rows:
                    return
                yield rows

    def close(self) -> None:
        self._conn.close()
