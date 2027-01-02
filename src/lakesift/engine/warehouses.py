# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 JeonDaehong
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Data warehouses as a side of a comparison: Amazon Redshift and Databricks SQL.

Both are written from the vendors' documentation and have not been run against the services yet.
So every session checks itself first: :meth:`WarehouseSide.probe` prints known values with the
expressions the comparison uses and compares them with the reference in
:mod:`lakesift.engine.normalize`; a service that prints one of them differently is refused.

What could make a comparison say "same" without having seen every row and every value is refused
as well, before and after the rows are read: row-level security, masked columns, views, a table
replaced meanwhile, and a result with fewer rows than the table holds.
"""

from __future__ import annotations

import datetime as _dt
import decimal
import hashlib
import json
import re
from typing import Any, Sequence

from lakesift import rules
from lakesift.redact import redact_error

from . import normalize as n
from .dialects import DatabricksDialect, Dialect, RedshiftDialect
from .sides import Side, SideError, _first_line, check_read_only

# -- the self-check: values every engine must print alike ------------------------------------------

_D = decimal.Decimal
_UTC = _dt.timezone.utc
_TEXTS = ("", "A", "a", "a ", " a", "it", "caf\u00e9 \u6f22\u5b57 \U0001f600", "N", "\u00df\u0130")
_FLOATS = ("0.1", "-1.5", "1", "3", "1e22", "123456789.123", "9007199254740993", "1e-300",
           "1.7976931348623157e308", "1e-307")
_STAMPS = ("0001-01-01 00:00:00.000001", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00",
           "2024-02-29 12:34:56.789012", "9999-12-31 23:59:59.999999")
_DAYS = ("0001-01-01", "1969-12-31", "1970-01-01", "2024-02-29", "9999-12-31")


def _stamp(text: str) -> _dt.datetime:
    return _dt.datetime.fromisoformat(text)


def probe_values(d: Dialect, family: str) -> list[tuple[str, str, Any]]:
    """``(literal SQL, rule type, Python value)`` for one family. No backslash and no quote
    inside a literal, so the text is the same under any string-literal rules."""
    dbl, flt = d.double_type, d.float32_type
    databricks = d.name == "databricks"
    if family == n.INT:
        return [(f"CAST('{v}' AS BIGINT)", "BIGINT", v)
                for v in (0, 7, -1, 2**63 - 1, -2**63, 10**15)]
    if family == n.DECIMAL:
        return [(f"CAST('{v}' AS DECIMAL({p},{s}))", f"DECIMAL({p},{s})", _D(v)) for v, p, s in (
            ("0", 38, 10), ("0.0000000001", 38, 10), ("-0.5", 10, 2), ("100", 10, 2),
            ("100", 10, 0), ("-12345678901234567890.1", 38, 5), ("9" * 38, 38, 0),
            ("0." + "9" * 37, 38, 37))]
    if family == n.FLOAT:
        # Redshift documents 1E-307 as its smallest double; Databricks has the subnormal ones
        small = ("4.9e-324", "2.5e-310") if databricks else ()
        out = [(f"CAST('{v}' AS {dbl})", "DOUBLE", float(v)) for v in _FLOATS + small]
        out += [(f"CAST(CAST('0' AS {dbl}) * CAST('-1' AS {dbl}) AS {dbl})", "DOUBLE", -0.0),
                (d.pos_inf(), "DOUBLE", float("inf")), (d.neg_inf(), "DOUBLE", float("-inf")),
                (f"CAST('NaN' AS {dbl})", "DOUBLE", float("nan"))]
        out += [(f"CAST('{v}' AS {flt})", "FLOAT", rules.to_float(_D(v), "FLOAT"))
                for v in ("0.1", "16777216", "-2.5")]
        return out
    if family == n.BOOL:
        return [("(1 = 1)", "BOOLEAN", True), ("(1 = 0)", "BOOLEAN", False)]
    if family == n.TEXT:
        text = "STRING" if databricks else "VARCHAR(64)"
        return [(f"CAST('{v}' AS {text})", "VARCHAR", v) for v in _TEXTS]
    if family == n.DATE:
        return [(f"DATE '{v}'", "DATE", _dt.date.fromisoformat(v)) for v in _DAYS]
    if family == n.TS:
        word = "TIMESTAMP_NTZ" if databricks else "TIMESTAMP"
        return [(f"{word} '{v}'", "TIMESTAMP", _stamp(v)) for v in _STAMPS]
    if family == n.TSTZ:
        word = "TIMESTAMP" if databricks else "TIMESTAMPTZ"
        t = "TIMESTAMP WITH TIME ZONE"
        return ([(f"CAST('{v}+00:00' AS {word})", t, _stamp(v).replace(tzinfo=_UTC))
                 for v in _STAMPS]
                + [(f"CAST('2024-02-29 12:34:56.789012+09:00' AS {word})", t,
                    _stamp("2024-02-29 03:34:56.789012").replace(tzinfo=_UTC))])
    if family == n.BLOB:
        lit = "unhex('{}')" if databricks else "FROM_HEX('{}')"
        return [(lit.format(v), "BLOB", bytes.fromhex(v)) for v in ("00ff41", "0a5c27")]
    return []


def probe_checks(d: Dialect, family: str) -> list[tuple[str, str, str | None]]:
    """``(literal SQL, expression over {v}, expected text)`` for every form the comparison
    uses with values of ``family``."""
    out: list[tuple[str, str, str | None]] = []
    literals = probe_values(d, family)

    def add(lit: str, t: str, value: Any, mode: str) -> None:
        want = n.canonical_text(value, mode, t)
        fp = want
        if mode == n.M_FLOAT or (mode in n.EXACT_AS_FLOAT_MODES and not want.startswith("x")):
            fp = n.float_fp_text(float(want))
        expr = d.fp_canon("{v}", family, mode, t)
        out.append((lit, expr, fp))
        digest = hashlib.md5(want.encode()).hexdigest() if mode in n.UNBOUNDED_MODES else fp
        out.append((lit, d.field(expr, mode, True), n.field_text(digest)))

    for lit, t, value in literals:
        modes = {n.INT: (n.M_EXACT, n.M_FLOAT_RT, n.M_FLOAT32_RT), n.DECIMAL: (n.M_EXACT,),
                 n.FLOAT: (n.M_FLOAT,), n.BOOL: (n.M_BOOL,), n.TEXT: (n.M_TEXT,),
                 n.DATE: (n.M_DATE, n.M_DATE_US, n.M_DATE_NS), n.TS: (n.M_TS_US, n.M_US_AS_NS),
                 n.TSTZ: (n.M_TS_US, n.M_US_AS_NS), n.BLOB: (n.M_BLOB,)}[family]
        for mode in modes:
            add(lit, t, value, mode)
    if literals:  # NULL stays NULL, and its field is the NULL mark
        lit, t, _ = literals[0]
        mode = n.own_mode(family)
        null = f"(CASE WHEN 1 = 0 THEN {lit} END)"
        expr = d.fp_canon("{v}", family, mode, t)
        out.append((null, expr, None))
        out.append((null, d.field(expr, mode, True), n.NULL_TOKEN))
    return out


def hash_checks(d: Dialect) -> list[tuple[str, str, str | None]]:
    """The fingerprint's own arithmetic: md5 of non-ASCII text, its 32 and 64 leading bits."""
    out: list[tuple[str, str, str | None]] = []
    for lit, _, text in probe_values(d, n.TEXT):
        digest = hashlib.md5(text.encode()).hexdigest()
        out.append((lit, "md5({v})", digest))
        out.append((lit, d.to_text(d.hex32("md5({v})", 1)), str(int(digest[:8], 16))))
        out.append((lit, d.to_text(d.hex64("md5({v})")), str(n.signed64(digest))))
    text = "STRING" if d.name == "databricks" else "VARCHAR(64)"
    for h in ("7fffffffffffffff", "8000000000000000", "ffffffffffffffff", "0000000000000000",
              "00000000ffffffff", "ffffffff00000000"):
        out.append((f"CAST('{h}' AS {text})", d.to_text(d.hex64("{v}")), str(n.signed64(h))))
    return out


class WarehouseSide(Side):
    """What the two warehouses share: guarded statements on one DB-API connection, the
    self-check, row counts, and clean errors."""

    product = "the warehouse"
    snapshot = True
    live = True
    # compare() fetches rows without the count checks and confirm() a warehouse needs
    supports_compare = False
    _extra_reads: tuple[str, ...] = ()
    _escapes = "'"  # quote characters inside which a backslash could be an escape

    def __init__(self, connection, dialect: Dialect, label: str, secrets: Sequence[str] = ()) -> None:
        super().__init__()
        self.dialect = dialect
        self.label = label
        self._conn = connection
        self._secrets = tuple(s for s in secrets if s)
        self._in_pass = False
        self._columns: list[tuple[str, str]] | None = None
        self._probed: set[str] = set()
        self._rows: int | None = None

    # -- statements ----------------------------------------------------------------------
    def _guard(self, sql: str) -> str:
        return check_read_only(sql, self._extra_reads, self._escapes)

    def _cursor(self):
        return self._conn.cursor()

    def _send(self, cur, sql: str, params: Sequence[Any]) -> None:
        raise NotImplementedError

    def _error(self, exc: BaseException) -> SideError:
        return SideError(f"{self.product} error: {clean_error(exc, self._secrets)}")

    def _query(self, sql: str, params: Sequence[Any] = (), *, fetch: bool = True) -> list[tuple]:
        return self._query_named(sql, params, fetch=fetch)[1]

    def _query_named(self, sql: str, params: Sequence[Any] = (), *,
                     fetch: bool = True) -> tuple[list[str], list[tuple]]:
        """Column names (lower case) and rows."""
        self._guard(sql)
        try:
            cur = self._cursor()
            try:
                self._send(cur, sql, params)
                if not fetch:
                    return [], []
                names = [_text(c[0]).lower() for c in (cur.description or [])]
                return names, [tuple(r) for r in cur.fetchall()]
            finally:
                cur.close()
        except SideError:
            raise
        except Exception as exc:  # the drivers raise many classes; none may leak a secret
            raise self._error(exc) from None

    def _execute(self, sql: str, params: Sequence[Any]) -> list[tuple]:
        if not self._in_pass:
            raise SideError("query outside a pass")
        return self._query(sql, params)

    def _stream(self, sql: str, batch_rows: int):
        if not self._in_pass:
            raise SideError("query outside a pass")
        self._guard(sql)
        try:
            cur = self._cursor()
            try:
                self._send(cur, sql, ())
                while True:
                    rows = [tuple(r) for r in cur.fetchmany(batch_rows)]
                    if not rows:
                        return
                    yield rows
            finally:
                cur.close()
        except SideError:
            raise
        except Exception as exc:
            raise self._error(exc) from None

    # -- checks --------------------------------------------------------------------------
    def probe(self, families: set[str]) -> None:
        """Print known values with this service and compare them with the reference; SideError
        on the first difference. Once per family and connection."""
        todo = sorted(families - self._probed - {n.UNSUPPORTED})
        checks = [] if "hash" in self._probed else [("hash", c) for c in hash_checks(self.dialect)]
        for fam in todo:
            checks += [(fam, c) for c in probe_checks(self.dialect, fam)]
        for start in range(0, len(checks), 40):
            part = checks[start:start + 40]
            values = list(dict.fromkeys(c[0] for _, c in part))
            inner = "SELECT " + ", ".join(f"{lit} AS v{i}" for i, lit in enumerate(values))
            outer = ", ".join(f"{c[1].replace('{v}', f'v{values.index(c[0])}')} AS r{i}"
                              for i, (_, c) in enumerate(part))
            rows = self._query(f"SELECT {outer} FROM ({self._as_stored(inner)}) p")
            if len(rows) != 1 or len(rows[0]) != len(part):
                raise SideError(f"{self.product} did not answer the self-check")
            for (fam, (lit, _, want)), got in zip(part, rows[0]):
                if (None if got is None else _text(got)) != want:
                    raise SideError(
                        f"{self.product} prints a known {fam} value differently than lake-sift "
                        f"expects ({lit}); a comparison could be wrong, so it is refused")
        if "hash" not in self._probed:
            big = ("7fffffffffffffff", "7ffffffffffffffe", "7ffffffffffffffd")
            first, *rest = (f"SELECT {self._literal(h)} AS h" for h in big)
            total = self._query(f"SELECT sum({self.dialect.hex64('h')}) FROM "
                                f"({' UNION ALL '.join([*rest, self._as_stored(first)])}) p")
            if int(total[0][0]) != sum(int(h, 16) for h in big):
                raise SideError(f"{self.product} does not add 64-bit hashes exactly")
        self._probed |= set(todo) | {"hash"}

    def _as_stored(self, select: str) -> str:
        """``select``, one row of constants, so that the service works with them as it does with
        the values of a table."""
        return select

    def _literal(self, text: str) -> str:
        return f"CAST('{text}' AS {self.dialect.text_type})"

    def _probe_columns(self) -> None:
        self.probe({self.dialect.family(t) for _, t in self.columns()})

    def count_rows(self) -> int:
        """``count(*)`` in the current pass (kept: the pass sees one version of the table)."""
        if self._rows is None:
            if not self._in_pass:
                raise SideError("query outside a pass")
            self.metrics.queries += 1
            self._rows = int(self._query(f"SELECT count(*) FROM {self.source_sql()}")[0][0])
        return self._rows

    def estimate_rows(self) -> int:
        if self._in_pass:
            return self.count_rows()
        self.metrics.queries += 1  # only sizes the buckets
        return int(self._query(f"SELECT count(*) FROM {self.source_sql()}")[0][0])

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:  # nothing is lost: every row needed was read and counted
            pass


def _text(v: Any) -> str:
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)


def clean_error(exc: BaseException, secrets: Sequence[str]) -> str:
    """First line of a driver's message, without the password or token and without quoted
    values. The server's message is all it holds: never the statement or the connection."""
    arg = exc.args[0] if exc.args else None
    if isinstance(arg, dict):  # redshift_connector: the server's fields, "M" is the message
        text = _text(arg.get("M") or type(exc).__name__)
    else:
        text = _first_line(exc)
    for s in secrets:
        text = text.replace(s, "***")
    return redact_error(text)[:500]


# -- Amazon Redshift --------------------------------------------------------------------------------


class RedshiftSide(WarehouseSide):
    """An ordinary Redshift table, read in one ``READ ONLY`` transaction.

    From the documentation (Redshift Database Developer Guide):

    * The transaction's snapshot is taken by its first SELECT, under SNAPSHOT and SERIALIZABLE
      isolation alike. TRUNCATE commits at once and needs an exclusive lock, so the first SELECT
      reads the compared table: its ACCESS SHARE lock (seen in SVV_TRANSACTIONS) then keeps
      TRUNCATE, DROP and ALTER out until the pass ends.
    * Row-level security filters rows without an error; the plan shows it as ``RLS SecureScan``.
    * Dynamic data masking is visible only to a superuser or a user with ``sys:secadmin``;
      others see no policy at all, so for them masked values cannot be told from real ones.
      They are refused, unless ``allow_unverified_masking`` says that nothing is masked; then
      ``masking_unverified`` records that nobody checked it.
    * External tables are outside the snapshot, and a view can hide rows: both are refused.
    * Text is hashed and compared as its MD5 under ``COLLATE(..., 'case_sensitive')``. That MD5
      sees the exact characters of a ``case_insensitive`` column too (seen on the service).
    """

    product = "Redshift"
    _extra_reads = ("EXPLAIN",)
    # Without the last one Redshift folds quoted names to lower case too: of two columns "a" and
    # "A" it would read one twice and the other never.
    _SETTINGS = (("timezone", "UTC"), ("enable_result_cache_for_session", "off"),
                 ("enable_case_sensitive_identifier", "true"))

    def __init__(self, connection, table: str, *, schema: str = "public",
                 label: str | None = None, secrets: Sequence[str] = ()) -> None:
        super().__init__(connection, RedshiftDialect(), label or f"redshift:{schema}.{table}",
                         secrets)
        self._schema, self._table = schema, table
        self._from = f"{self.dialect.quote(schema)}.{self.dialect.quote(table)}"
        self._oid: int | None = None
        self.allow_unverified_masking = False
        self.masking_unverified = False  # set once a pass relied on the user's word
        self._pass_columns: list[tuple[str, str]] | None = None
        try:
            connection.autocommit = True  # lake-sift begins its own READ ONLY transactions
        except Exception as exc:
            raise self._error(exc) from None
        for name, value in self._SETTINGS:
            self._query(f"SET {name} TO '{value}'", fetch=False)
        if _text(self._query("SELECT db_collation()")[0][0]) != "case_sensitive":
            raise SideError("the Redshift database compares text without case (its collation is "
                            "not case_sensitive); lake-sift compares exact text and refuses it")

    def _error(self, exc: BaseException) -> SideError:
        # The service itself refuses such a table while enable_case_sensitive_identifier is not
        # the user's default, and it says so to users who cannot see the policies as well.
        text = clean_error(exc, self._secrets)
        for mark, what in (("DDM protected relation", "a masking policy is attached to"),
                           ("RLS protected relation", "row-level security is on for")):
            if mark in text:
                return SideError(f"{what} {self.label}, so values or rows could be hidden; compare a "
                                 "table without one")
        return super()._error(exc)

    def _send(self, cur, sql: str, params: Sequence[Any]) -> None:
        cur.paramstyle = "qmark"  # generated SQL holds % (modulo), never ? outside quotes
        if params:
            cur.execute(sql, tuple(params))
        else:
            cur.execute(sql)

    def _check_settings(self) -> None:
        got = self._query("SELECT " + ", ".join(f"current_setting('{k}')" for k, _ in self._SETTINGS))
        same = {"off": "off", "false": "off", "on": "on", "true": "on"}
        for (name, value), have in zip(self._SETTINGS, got[0]):
            a, b = _text(have).lower(), value.lower()
            if same.get(a, a) != same.get(b, b):
                raise SideError(f"Redshift did not keep {name} = {value}; connect without a "
                                "pooler that drops session settings")

    def _relation(self) -> tuple[int, str]:
        rows = self._query(
            "SELECT c.oid, c.relkind FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace "
            "WHERE s.nspname = ? AND c.relname = ?", (self._schema, self._table))
        if len(rows) != 1:
            raise SideError(f"table not found in this database, or not visible: {self.label} "
                            "(external and shared tables are not supported)")
        kind = _text(rows[0][1])
        if kind != "r":
            raise SideError(f"{self.label} is not an ordinary table; a view can hide rows or "
                            "change while it is read, so compare the table behind it")
        return int(rows[0][0]), kind

    def columns(self) -> list[tuple[str, str]]:
        oid, _ = self._relation()
        rows = self._query(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = ? AND attnum > 0 AND NOT attisdropped ORDER BY attnum", (oid,))
        cols = [(_text(r[0]), _text(r[1])) for r in rows]
        if not cols:
            raise SideError(f"no columns found: {self.label}")
        if self._pass_columns is not None and cols != self._pass_columns:
            raise SideError(f"the columns of {self.label} changed while it was read; run the "
                            "comparison again")
        self._columns = cols
        return list(cols)

    def _read(self, name: str, db_type: str) -> str:
        """A column as the comparison sees it. Text: exact, whatever the column's collation;
        CHAR without its padding, which Redshift says is not significant."""
        q = self.dialect.quote(name)
        if self.dialect.family(db_type) != n.TEXT:
            return q
        m = re.match(r"^(?:character|bpchar)(?:\((\d+)\))?$", db_type.lower().strip())
        value = f"RTRIM(CAST({q} AS VARCHAR({m.group(1) or 4096})), ' ')" if m else q
        return f"COLLATE({value}, 'case_sensitive') AS {q}"

    def source_sql(self) -> str:
        if self._columns is None:
            self.columns()
        cols = ", ".join(self._read(c, t) for c, t in self._columns)
        return f"(SELECT {cols} FROM {self._from}) AS lakesift_src"

    def _as_stored(self, select: str) -> str:
        """With no row of the compared table added. A query of constants alone runs where NaN =
        NaN; the rows of a table are read where it is not. ``WHERE 1 = 0`` would not do: Redshift
        then leaves the table out. Seen on the service."""
        col = self.dialect.quote((self._columns or self.columns())[0][0])
        return f"{select} UNION ALL {select} FROM {self._from} WHERE {col} IS NULL AND {col} IS NOT NULL"

    def begin_pass(self, snapshot_id: str | None = None, also_lock: Sequence[str] = ()) -> None:
        self._rows = self._oid = self._pass_columns = None
        self._query("BEGIN READ ONLY", fetch=False)
        self._in_pass = True
        # The first query: takes the snapshot and the table's ACCESS SHARE lock.
        self._query(f"SELECT 1 FROM {self._from} LIMIT 1")
        self._oid, _ = self._relation()
        self._check_settings()
        self._check_table()
        self._pass_columns = self.columns()  # from here to the end of the pass, only these
        self._probe_columns()

    def _check_table(self) -> None:
        """Nothing hides rows or values, and nobody can swap the rows while we read."""
        lock = self._query(
            "SELECT count(*) FROM svv_transactions WHERE pid = pg_backend_pid() "
            f"AND relation = {int(self._oid)} AND lock_mode = 'AccessShareLock' AND granted")
        if int(lock[0][0]) < 1:
            raise SideError(f"Redshift shows no lock on {self.label} in this transaction, so the "
                            "table could be truncated while it is read")
        plan = [_text(r[0]) for r in self._query(f"EXPLAIN SELECT * FROM {self._from}")]
        text = "\n".join(plan)
        if re.search(r"secure\s*scan", text, re.I):
            # The plan shows it to superusers and sys:secadmin too, although they get every row.
            raise SideError(f"row-level security is on for {self.label}, so rows could be hidden; "
                            "compare a table without it")
        if not re.search(r"\bSeq Scan on\b", text):
            raise SideError(f"Redshift did not show a plain scan of {self.label} in its plan, so "
                            "hidden rows cannot be ruled out")
        # Asked first and of every user: a policy that is seen refuses, whatever the user said.
        masks = self._query("SELECT count(*) FROM svv_attached_masking_policy "
                            "WHERE lower(schema_name) = ? AND lower(table_name) = ?",
                            (self._schema.lower(), self._table.lower()))
        if int(masks[0][0]) != 0:
            raise SideError(f"a masking policy is attached to {self.label}, so values could be "
                            "read masked; compare a table without one")
        sees = self._query("SELECT superuser OR user_is_member_of(current_user, 'sys:secadmin') "
                           "FROM svv_user_info WHERE user_name = current_user")
        if len(sees) != 1 or sees[0][0] is not True:
            if not self.allow_unverified_masking:
                raise SideError("this Redshift user cannot see masking policies, so lake-sift cannot "
                                "tell masked values from real ones; connect as a superuser or a user "
                                "granted the role sys:secadmin, or pass --allow-unverified-masking if "
                                "you know that no value is masked for this user")
            self.masking_unverified = True

    def confirm(self) -> None:
        oid, _ = self._relation()
        if oid != self._oid:
            raise SideError(f"{self.label} was replaced while it was read; run the comparison again")
        self.columns()
        self._check_settings()
        self._check_table()

    def pass_info(self) -> dict[str, Any]:
        return {"isolation": "snapshot", "read_only": True}

    def end_pass(self) -> None:
        if self._in_pass:
            self._in_pass = False
            self._pass_columns = None
            self._query("ROLLBACK", fetch=False)


# -- Databricks -------------------------------------------------------------------------------------


class DatabricksSide(WarehouseSide):
    """A Unity Catalog Delta table read at one version through a SQL warehouse.

    From the documentation (Databricks SQL language manual):

    * Every query names ``VERSION AS OF n``, so all reads see one version of the table.
    * Row filters and column masks are listed in ``information_schema``, in ``DESCRIBE TABLE
      EXTENDED ... AS JSON`` and, for policies inherited from the catalog or schema, by ``SHOW
      EFFECTIVE POLICIES``. All three must be readable and empty. Views are refused.
    * Session settings that change results (ANSI mode, time zone) are set and read back.
    """

    product = "Databricks"
    _extra_reads = ("DESCRIBE",)
    _escapes = "'\""

    def __init__(self, connection, catalog: str, schema: str, table: str, *,
                 version: int | None = None, label: str | None = None,
                 secrets: Sequence[str] = ()) -> None:
        super().__init__(connection, DatabricksDialect(),
                         label or f"databricks:{catalog}.{schema}.{table}", secrets)
        self._names = (catalog, schema, table)
        self._from = ".".join(self.dialect.quote(p) for p in self._names)
        self._version = None if version is None else int(version)
        self._id: str | None = None
        self._query("SET ansi_mode = true", fetch=False)
        self._query("SET TIME ZONE 'UTC'", fetch=False)

    def _send(self, cur, sql: str, params: Sequence[Any]) -> None:
        if params:
            cur.execute(sql, list(params))  # native parameters, never pasted into the text
        else:
            cur.execute(sql)

    def _one(self, sql: str, what: str) -> dict[str, Any]:
        names, rows = self._query_named(sql)
        if len(rows) != 1:
            raise SideError(f"Databricks gave no {what} for {self.label}")
        return dict(zip(names, rows[0]))

    def _pin(self) -> int:
        """The version every query of this side reads: the one asked for, else the newest now."""
        if self._version is None:
            row = self._one(f"DESCRIBE HISTORY {self._from} LIMIT 1", "history")
            if row.get("version") is None:
                raise SideError(f"Databricks gave no version for {self.label}")
            self._version = int(row["version"])
        return self._version

    def source_sql(self) -> str:
        return f"{self._from} VERSION AS OF {self._pin()}"

    def _check_table(self) -> None:
        detail = self._one(f"DESCRIBE DETAIL {self._from}", "table details")
        if _text(detail.get("format")).lower() != "delta" or not detail.get("id"):
            raise SideError(f"{self.label} is not a Delta table; only Delta tables can be read "
                            "at a fixed version")
        if self._id is None:
            self._id = _text(detail["id"])
        elif self._id != _text(detail["id"]):
            raise SideError(f"{self.label} was replaced while it was read; run the comparison again")
        names, rows = self._query_named(f"DESCRIBE TABLE EXTENDED {self._from} AS JSON")
        try:
            meta = json.loads(_text(rows[0][0]))
            kind, provider = str(meta["type"]).upper(), str(meta["provider"]).lower()
        except (IndexError, KeyError, TypeError, ValueError):
            raise SideError(f"Databricks did not describe {self.label} as documented, so its row "
                            "filters and column masks cannot be checked") from None
        if kind not in ("MANAGED", "EXTERNAL") or provider != "delta":
            raise SideError(f"{self.label} is not a plain managed or external Delta table "
                            f"({kind.lower()}); a view or another kind can hide rows")
        if meta.get("row_filter"):
            raise self._hidden("a row filter")
        if meta.get("column_masks"):
            raise self._hidden("a column mask")
        catalog, schema, table = self._names
        for view, what in (("row_filters", "a row filter"), ("column_masks", "a column mask")):
            got = self._query(
                f"SELECT count(*) FROM {self.dialect.quote(catalog)}.information_schema.{view} "
                "WHERE lower(table_schema) = lower(?) AND lower(table_name) = lower(?)",
                (schema, table))
            if int(got[0][0]) != 0:
                raise self._hidden(what)
        try:
            names, rows = self._query_named(f"SHOW EFFECTIVE POLICIES ON TABLE {self._from}")
        except SideError as e:
            raise SideError(f"cannot list the access policies that apply to {self.label}, so "
                            "hidden rows or masked values cannot be ruled out; the user needs "
                            f"READ METADATA or MANAGE on the table, or must own it ({e})") from None
        at = [i for i, c in enumerate(names) if re.sub(r"[^a-z]", "", c) == "policytype"]
        if len(at) != 1:
            raise SideError("Databricks did not list access policies as documented, so hidden "
                            "rows or masked values cannot be ruled out")
        for r in rows:
            # GRANT and DENY decide whether a query runs at all; anything else can change rows
            if _text(r[at[0]]).strip().upper() not in ("GRANT", "DENY"):
                raise self._hidden("an access policy that filters rows or masks columns")

    def _hidden(self, what: str) -> SideError:
        return SideError(f"{what} applies to {self.label}, so rows could be hidden or values "
                         "masked; compare a table without one")

    def _check_settings(self) -> None:
        row = self._query("SET ansi_mode")
        if len(row) != 1 or _text(row[0][-1]).lower() != "true":
            raise SideError("Databricks did not keep ansi_mode = true")
        zone, coll = self._query("SELECT current_timezone(), collation('x')")[0]
        if _text(zone) not in ("UTC", "Etc/UTC"):
            raise SideError("Databricks did not keep the session time zone at UTC")
        if _text(coll).upper().split(".")[-1] != "UTF8_BINARY":
            raise SideError("the Databricks session compares text by a collation other than "
                            "UTF8_BINARY; lake-sift compares exact text and refuses it")

    def columns(self) -> list[tuple[str, str]]:
        if self._id is None:
            self._check_table()  # nothing is read from a table with a filter or mask
        rows = self._query(f"DESCRIBE QUERY SELECT * FROM {self.source_sql()}")
        cols = [(_text(r[0]), _text(r[1])) for r in rows]
        if not cols:
            raise SideError(f"no columns found: {self.label}")
        self._columns = cols
        return list(cols)

    def begin_pass(self, snapshot_id: str | None = None, also_lock: Sequence[str] = ()) -> None:
        self._rows = None
        self._in_pass = True
        self._check_settings()
        self._check_table()
        self._probe_columns()

    def confirm(self) -> None:
        self._check_settings()
        self._check_table()

    def pass_info(self) -> dict[str, Any]:
        return {"isolation": f"Delta version {self._pin()}", "read_only": True,
                "version": self._pin()}

    def end_pass(self) -> None:
        self._in_pass = False
