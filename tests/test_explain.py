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

"""Explanations of differences (`lakesift.explain`): random tables with common damage done to one
side, checked against a plain Python count of each pattern, for both engines and PostgreSQL; and
that an explanation never changes a count, an exit code, or shows a value by default.

LAKESIFT_EXPLAIN_SEEDS sets the number of random tables.
"""

from __future__ import annotations

import collections
import datetime as dt
import json
import os
import random
import re
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from fractions import Fraction

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
import lakesift.explain as ex
from lakesift import ParquetSource, diff, rules
from lakesift.cli import app

SEEDS = int(os.environ.get("LAKESIFT_EXPLAIN_SEEDS", "40"))
runner = CliRunner()
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
WS = " \t\n\r"
EPOCH = dt.datetime(1970, 1, 1)


def _parquet(path, sql: str) -> str:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


def _run(*args):
    r = runner.invoke(app, [*map(str, args)])
    return r.exit_code, _ANSI.sub("", r.stdout), _ANSI.sub("", r.stderr)


def _pair(tmp_path, left: str, right: str) -> tuple[str, str]:
    return _parquet(tmp_path / "l.parquet", left), _parquet(tmp_path / "r.parquet", right)


def _items(tmp_path, left: str, right: str, *args, key="id", engine="sql"):
    code, out, err = _run(*_pair(tmp_path, left, right), "-k", key, "--json", "--engine", engine, *args)
    assert code == 1, (out, err)
    j = json.loads(out)
    assert j["explanations"]["status"] == "done", j["explanations"]
    return j["explanations"]["items"]


def _one(items, kind):
    found = [i for i in items if i["kind"] == kind]
    assert len(found) == 1, items
    return found[0]


# --- the random oracle ------------------------------------------------------------------------

# column -> (left type, right type)
TYPES = {
    "s": [("VARCHAR", "VARCHAR")],
    "t": [("TIMESTAMP", "TIMESTAMP"), ("TIMESTAMP", "TIMESTAMP_NS"), ("DATE", "DATE"),
          ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE"), ("TIMESTAMP_S", "TIMESTAMP"), ("DATE", "TIMESTAMP")],
    "x": [("DOUBLE", "DOUBLE"), ("DECIMAL(12,4)", "DECIMAL(12,2)"), ("DECIMAL(12,4)", "DOUBLE"),
          ("DOUBLE", "INTEGER"), ("DECIMAL(30,20)", "DECIMAL(30,20)")],
}
WORDS = ["", "a", "Ab", "seoul", "Seoul City", "caf\u00e9 au lait", "abcdefghij", "ABCDEFGHIJKL", "x y ", "\u00c9t\u00e9"]


def _damage_text(rng, v, cut):
    op = rng.choice(["same", "same", "space", "case", "both", "cut", "null", "other"])
    if v is None or op == "same":
        return v if rng.random() < 0.9 else ""
    if op == "null":
        return None
    return {"space": v + rng.choice([" ", "  ", "\t", "\r\n"]), "case": v.upper(),
            "both": v.lower() + " ", "cut": v[:cut], "other": rng.choice(WORDS)}[op]


def _fit(v, t):
    """A value as it is stored in a column of type `t`."""
    if v is None:
        return None
    m = rules.DECIMAL_TYPE.fullmatch(t)
    if m:
        return Decimal(v).quantize(Decimal(1).scaleb(-int(m.group(2))), rounding=ROUND_HALF_UP)
    if t == "INTEGER":
        return int(Decimal(v).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    if t == "DOUBLE":
        return float(v)
    if t == "DATE":
        return v.date() if isinstance(v, dt.datetime) else v
    if t == "TIMESTAMP_S":
        return v.replace(microsecond=0)
    return v


def _literal(v, t):
    if v is None:
        return f"CAST(NULL AS {t})"
    if t == "VARCHAR":
        body = "".join(c if c not in WS or c == " " else f"' || chr({ord(c)}) || '" for c in v)
        return f"('{body}')"
    if t == "DOUBLE":
        return f"CAST('{v!r}' AS DOUBLE)"
    if t == "TIMESTAMP WITH TIME ZONE":
        return f"CAST('{v}+00' AS TIMESTAMPTZ)"
    return f"CAST('{v}' AS {t})"


def _sql(rows, types):
    cols = ["k", *types]
    kt = {"k": "VARCHAR", **types}
    out = " UNION ALL ".join("SELECT " + ", ".join(f"{_literal(r[c], kt[c])} AS {c}" for c in cols) for r in rows)
    return out or "SELECT " + ", ".join(f"CAST(NULL AS {kt[c]}) AS {c}" for c in cols) + " WHERE FALSE"


def _tables(seed):
    rng = random.Random(seed)
    types = {c: rng.choice(TYPES[c]) for c in rng.sample(sorted(TYPES), rng.randint(1, 3))}
    n = rng.randint(1, 60)
    hours = rng.choice([9, -5, 1, 24, 13.37])
    since, cut, places = rng.randint(0, n), rng.randint(1, 8), rng.randint(0, 3)
    left, right = [], []
    for i in range(n):
        base = f"Key{i // 2}"
        k = base if i % 2 else base.lower() if rng.random() < 0.3 else f"{base}x"
        a = {"k": k}
        a["s"] = rng.choice([*WORDS, None])
        a["t"] = EPOCH + dt.timedelta(days=19000 + i, seconds=rng.randint(0, 86399)) if rng.random() < 0.95 else None
        a["x"] = None if rng.random() < 0.05 else Decimal(rng.randint(-10**6, 10**6)).scaleb(-rng.randint(0, 4))
        b = dict(a)
        b["s"] = _damage_text(rng, a["s"], cut)
        if a["t"] is not None and i >= since and rng.random() < 0.95:
            b["t"] = a["t"] + dt.timedelta(hours=hours)
        if a["x"] is not None:
            q = Decimal(1).scaleb(-places)
            b["x"] = rng.choice([a["x"], a["x"].quantize(q, rounding=ROUND_DOWN),
                                 a["x"].quantize(q, rounding=ROUND_HALF_UP), a["x"] + 1])
        if rng.random() < 0.15:
            b["k"] = rng.choice([k + " ", k.upper(), k.swapcase() + "  ", k + "?"])
        if rng.random() < 0.95:
            left.append(a)
        if rng.random() < 0.95:
            right.append(b)

    def side(rows, j):
        seen, out = set(), []
        for r in rows:
            if r["k"] not in seen:
                seen.add(r["k"])
                out.append({"k": r["k"], **{c: _fit(r[c], t[j]) for c, t in types.items()}})
        return out

    return types, side(left, 0), side(right, 1)


def _instant(v):
    if v is None:
        return None
    d = (v if isinstance(v, dt.datetime) else dt.datetime(v.year, v.month, v.day)) - EPOCH
    return ((d.days * 86400 + d.seconds) * 10**6 + d.microseconds) * 1000


def _is_equal(a, b, lt, rt):
    if a is None or b is None:
        return a is b
    if lt == rt == "VARCHAR":
        return a == b
    if rules.family(lt) == rules.TEMPORAL:
        return _instant(a) == _instant(b)
    return rules.equal(a, b, lt, rt)


def _exact(v):
    """A number by its printed digits, as the explanation reads it."""
    return Fraction(Decimal(repr(v)) if isinstance(v, float) else Decimal(v))


def _places(q):
    n = 0
    while (q * 10**n).denominator != 1:
        n += 1
    return n


def _want(types, left, right):
    """{(kind, column, side): (fits, of, facts)} counted cell by cell."""
    lk, rk = {r["k"]: r for r in left}, {r["k"]: r for r in right}
    out = {}
    enough = lambda c, n, least: c >= least and c * 10 >= n  # noqa: E731
    for c, (lt, rt) in types.items():
        cells = [(lk[k][c], rk[k][c]) for k in lk if k in rk and not _is_equal(lk[k][c], rk[k][c], lt, rt)]
        n = len(cells)
        both = [(a, b) for a, b in cells if a is not None and b is not None]
        if c == "s":
            space = [(a, b) for a, b in both if a.rstrip(WS) == b.rstrip(WS)]
            if space:
                longer = {len(a) > len(b) if len(a) != len(b) else None for a, b in space}
                side = {True: "left", False: "right"}.get(longer.pop()) if len(longer) == 1 else None
                out[ex.TRAILING_SPACE, c, side] = (len(space), n, {})
            case = [1 for a, b in both if a.lower() == b.lower()]
            if case:
                out[ex.CASE, c, None] = (len(case), n, {})
            cs = [1 for a, b in both if a.rstrip(WS).lower() == b.rstrip(WS).lower()
                  and a.rstrip(WS) != b.rstrip(WS) and a.lower() != b.lower()]
            if cs:
                out[ex.CASE_AND_TRAILING_SPACE, c, None] = (len(cs), n, {})
            for side, hits in (("left", [1 for a, b in cells if a is None and b == ""]),
                               ("right", [1 for a, b in cells if b is None and a == ""])):
                if hits:
                    out[ex.NULL_VS_EMPTY, c, side] = (len(hits), n, {})
            for side, pairs in (("right", both), ("left", [(b, a) for a, b in both])):
                cut = [s for a, s in pairs if s and a != s and a.startswith(s) and a.rstrip(WS) != s.rstrip(WS)]
                best = None
                for unit, size in (("characters", len), ("bytes", lambda v: len(v.encode()))):
                    for length, k in collections.Counter(map(size, cut)).items():
                        if best is None or k > best[0] or (k == best[0] and unit == best[2] and length > best[1]):
                            best = (k, length, unit)
                if best and enough(best[0], n, 2):
                    out[ex.TRUNCATED_TEXT, c, side] = (best[0], n, {"length": best[1], "unit": best[2]})
        elif c == "x":
            for side, pairs in (("right", both), ("left", [(b, a) for a, b in both])):
                cut = rnd = fit = 0
                places = []
                for a, b in pairs:
                    a, b = _exact(a), _exact(b)
                    p = _places(b)
                    if p >= _places(a) or _places(a) > 18:
                        continue
                    unit = Fraction(1, 10**p)
                    is_cut = abs(b) <= abs(a) and abs(a - b) < unit
                    is_rnd = abs(a - b) * 2 <= unit
                    cut, rnd, fit = cut + is_cut, rnd + is_rnd, fit + (is_cut or is_rnd)
                    if is_cut or is_rnd:
                        places.append(p)
                if fit and enough(fit, n, 1):
                    out[ex.FEWER_DECIMALS, c, side] = (fit, n, {"decimals": max(places), "cut": cut, "rounded": rnd})
        else:
            by = collections.defaultdict(list)
            for a, b in both:
                by[_instant(b) - _instant(a)].append(_instant(a))
            shown = 0
            for d, at in sorted(by.items(), key=lambda t: (-len(t[1]), abs(t[0]), t[0]))[:10]:
                hours = Fraction(d, 3600 * 10**9)
                zone = (hours * 4).denominator == 1 and abs(hours) <= 14 or (lt == rt == "DATE" and abs(hours) == 24)
                if shown == 3 or not (enough(len(at), n, 2) if zone else len(at) >= 3 and 2 * len(at) >= n):
                    continue
                shown += 1
                every = [_instant(r[c]) for r in left if r[c] is not None]
                before, after = sum(v < min(at) for v in every), sum(v > max(at) for v in every)
                within = len(every) - before - after
                alone = (within - len(at)) * 10 <= within
                out[ex.TIME_SHIFT, c, ex.fmt_shift(d)] = (len(at), n, {
                    "rows_before": before, "rows_after": after, "rows_within": within, "zone_like": zone,
                    "start": bool(alone and before), "end": bool(alone and after)})
    fold = lambda k: k.rstrip(WS).lower()  # noqa: E731
    gone, new = [k for k in lk if k not in rk], [k for k in rk if k not in lk]
    for side, mine, its, whole in (("left", gone, new, lk), ("right", new, gone, rk)):
        n = collections.Counter()
        for k in mine:
            if any(k.rstrip(WS) == o.rstrip(WS) for o in its):
                n[ex.TRAILING_SPACE] += 1
            elif any(k.lower() == o.lower() for o in its):
                n[ex.CASE] += 1
            elif any(fold(k) == fold(o) for o in its):
                n[ex.CASE_AND_TRAILING_SPACE] += 1
            if any(fold(k) == fold(o) and k != o for o in whole):
                n[ex.KEY_COLLISION] += 1
        for kind, k in n.items():
            out[kind, None, side] = (k, len(mine), {})
    return out


def _got(items):
    out = {}
    for i in items:
        side = i["shift"] if i["kind"] == ex.TIME_SHIFT else i["side"]
        facts = {k: i[k] for k in ("length", "unit", "decimals", "cut", "rounded", "rows_before",
                                   "rows_after", "rows_within", "zone_like") if k in i}
        if i["kind"] == ex.TIME_SHIFT:
            facts.update(start=i["start"] is not None, end=i["end"] is not None)
        assert (i["kind"], i["column"], side) not in out
        out[i["kind"], i["column"], side] = (i["fits"], i["of"], facts)
    return out


@pytest.mark.parametrize("seed", range(SEEDS))
def test_explanations_match_a_count_in_python(seed, tmp_path, monkeypatch):
    types, left, right = _tables(seed)
    lp, rp = _pair(tmp_path, _sql(left, {c: t[0] for c, t in types.items()}),
                   _sql(right, {c: t[1] for c, t in types.items()}))
    want = _want(types, left, right)
    monkeypatch.setattr(core, "_BUCKET_ROWS", random.Random(seed).choice([1, 2, 5, 2000]))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    seen = []
    for engine in ("sql", "bucket"):
        code, out, err = _run(lp, rp, "-k", "k", "--json", "--engine", engine)
        assert code in (0, 1), err
        j = json.loads(out)
        assert j["explanations"]["status"] == "done", j["explanations"]
        assert _got(j["explanations"]["items"]) == want, engine
        off = json.loads(_run(lp, rp, "-k", "k", "--json", "--engine", engine, "--no-explain")[1])
        assert off["explanations"]["status"] == "off" and off["summary"] == j["summary"]
        seen.append(j["explanations"])
    assert seen[0] == seen[1]


def test_the_random_tables_cover_every_kind():
    kinds = {k for seed in range(40) for k, _, _ in _want(*_tables(seed))}
    assert kinds == {ex.TIME_SHIFT, ex.TRUNCATED_TEXT, ex.TRAILING_SPACE, ex.CASE, ex.FEWER_DECIMALS,
                     ex.CASE_AND_TRAILING_SPACE, ex.NULL_VS_EMPTY, ex.KEY_COLLISION}


# --- one case each ----------------------------------------------------------------------------

DAYS = "SELECT i AS id, TIMESTAMP '2024-01-01 10:00:00' + INTERVAL (i) DAY AS t FROM range(100) x(i)"


def test_a_shift_that_starts_on_a_day(tmp_path):
    right = ("SELECT id, CASE WHEN id >= 60 THEN t + INTERVAL 9 HOUR ELSE t END AS t FROM "
             f"({DAYS})")
    for engine in ("sql", "bucket"):
        i = _one(_items(tmp_path, DAYS, right, engine=engine), ex.TIME_SHIFT)
        assert (i["shift"], i["fits"], i["of"], i["zone_like"]) == ("+9h", 40, 40, True)
        assert (i["start"], i["end"], i["rows_before"], i["rows_within"]) == ("***", None, 60, 40)
        assert "2024" not in json.dumps(i) and "a certain value" in i["text"]
        shown = _one(_items(tmp_path, DAYS, right, "--show-values", engine=engine), ex.TIME_SHIFT)
        assert shown["start"] == "2024-03-01 10:00:00" and "2024-03-01 10:00:00" in shown["text"]


def test_a_shift_with_daylight_saving_time_gives_two(tmp_path):
    right = f"SELECT id, t + INTERVAL (CASE WHEN id BETWEEN 30 AND 70 THEN 2 ELSE 1 END) HOUR AS t FROM ({DAYS})"
    got = {i["shift"]: i["fits"] for i in _items(tmp_path, DAYS, right)}
    assert got == {"+1h": 59, "+2h": 41}


def test_unrelated_changes_are_not_explained(tmp_path):
    right = f"SELECT id, t + INTERVAL (id * id * 37 + 11) SECOND AS t FROM ({DAYS})"
    assert _items(tmp_path, DAYS, right) == []


def test_infinite_and_extreme_times_do_not_fail(tmp_path):
    for t in ("TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMPTZ", "DATE"):
        vals = ["infinity", "-infinity", "2024-01-01", "1700-01-01", "2200-01-01"]
        if t in ("TIMESTAMP_S", "TIMESTAMP_MS"):  # DuckDB 1.5 cannot write their infinity to Parquet
            vals = vals[2:]
        if t != "TIMESTAMP_NS":
            vals += ["9999-12-31", "0001-01-01"]
        if t == "DATE":
            vals += ["200000-01-01"]
        left = " UNION ALL ".join(f"SELECT {i} AS id, CAST('{v}' AS {t}) AS t" for i, v in enumerate(vals))
        right = " UNION ALL ".join(f"SELECT {i} AS id, CAST('{v}' AS {t}) AS t" for i, v in enumerate(vals[::-1]))
        _items(tmp_path, left, right)


def test_extreme_numbers_do_not_fail(tmp_path):
    for t, vals in (("DOUBLE", ["1e308", "nan", "inf", "1e-300", "0.1", "-1e17", "123456789012345678"]),
                    ("HUGEINT", ["170141183460469231731687303715884105727", "-170141183460469231731687303715884105728", "0"]),
                    ("DECIMAL(38,0)", ["9" * 38, "-" + "9" * 38, "1"]),
                    ("DECIMAL(38,37)", ["9." + "9" * 37, "-9." + "9" * 37, "0.1"]), ("FLOAT", ["3e38", "0.1", "nan"])):
        n = len(vals)
        left = " UNION ALL ".join(f"SELECT {i} AS id, CAST('{v}' AS {t}) AS x" for i, v in enumerate(vals))
        right = " UNION ALL ".join(f"SELECT {i} AS id, CAST('{vals[(i + 1) % n]}' AS {t}) AS x" for i in range(n))
        _items(tmp_path, left, right)


def test_text_cut_by_bytes(tmp_path):
    left = "SELECT i AS id, repeat('\u00e9', i % 3) || repeat('abc', 9) AS s FROM range(30) x(i)"
    right = "SELECT id, left(s, 10 - (id % 3)::INT) AS s FROM (" + left + ")"
    i = _one(_items(tmp_path, left, right), ex.TRUNCATED_TEXT)
    assert (i["side"], i["length"], i["unit"], i["fits"]) == ("right", 10, "bytes", 30)


def test_rounding_and_cutting_are_told_apart(tmp_path):
    left = "SELECT i AS id, CAST(i AS DECIMAL(12,4)) + 0.1277 AS x FROM range(50) t(i)"
    for fn, cut, rounded in (("round(x, 2)", 0, 50), ("trunc(x * 100) / 100", 50, 0)):
        right = f"SELECT id, CAST({fn} AS DECIMAL(12,2)) AS x FROM ({left})"
        i = _one(_items(tmp_path, left, right), ex.FEWER_DECIMALS)
        assert (i["fits"], i["decimals"], i["cut"], i["rounded"]) == (50, 2, cut, rounded), i


def test_key_that_collides_with_a_matched_key(tmp_path, monkeypatch):
    """The other key matched, so its bucket is equal on both sides: the bucket engine finds it
    all the same."""
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1)
    left = "SELECT 'k' || i AS id, i AS v FROM range(200) t(i) UNION ALL SELECT 'K7 ', 0"
    right = "SELECT 'k' || i AS id, i AS v FROM range(200) t(i)"
    for engine in ("sql", "bucket"):
        i = _one(_items(tmp_path, left, right, engine=engine), ex.KEY_COLLISION)
        assert (i["side"], i["fits"], i["of"], i["key"]) == ("left", 1, 1, ["id"])
        assert i["text"].startswith("warning:")


def test_a_key_of_several_columns(tmp_path):
    left = "SELECT i AS id, 'A' AS c, CAST(i AS DECIMAL(9,1)) AS n, 0 AS v FROM range(5) t(i)"
    right = "SELECT i AS id, 'a' AS c, CAST(i AS DOUBLE) AS n, 0 AS v FROM range(4) t(i)"
    items = _items(tmp_path, left, right, key="id,c,n")
    assert [(i["kind"], i["side"], i["fits"], i["of"]) for i in items] == [("case", "left", 4, 5), ("case", "right", 4, 4)]


def test_decimals_of_floats_printed_with_an_exponent(tmp_path):
    """DuckDB prints a double below 0.0001 or from 10^15 or so on as `3.21e-05`."""
    left = "SELECT i AS id, CAST('1.2' || (i + 10) || 'e-05' AS DOUBLE) AS x FROM range(50) t(i)"
    right = f"SELECT id, trunc(x * 1e6) / 1e6 AS x FROM ({left})"
    i = _one(_items(tmp_path, left, right), ex.FEWER_DECIMALS)
    assert (i["side"], i["fits"], i["of"], i["decimals"], i["cut"], i["rounded"]) == ("right", 50, 50, 6, 50, 41), i
    left = "SELECT i AS id, 1e17 + i * 1000 AS x FROM range(9) t(i)"
    assert _items(tmp_path, left, f"SELECT id, x + 64 AS x FROM ({left})") == []


def test_decimals_against_a_float_far_from_its_printed_digits(tmp_path):
    """The FLOAT 123456792 prints as 123456790.0, and the printed digits are what is compared."""
    left = "SELECT i AS id, CAST(123456790.4 AS DECIMAL(18,4)) AS x FROM range(5) t(i)"
    i = _one(_items(tmp_path, left, "SELECT i AS id, CAST(123456792 AS FLOAT) AS x FROM range(5) t(i)"), ex.FEWER_DECIMALS)
    assert (i["side"], i["fits"], i["of"], i["decimals"]) == ("right", 5, 5, 0)


def test_whole_numbers_have_no_decimals_to_lose(tmp_path):
    for lt, rt in (("BIGINT", "BIGINT"), ("INTEGER", "DECIMAL(9,0)")):
        left, right = (f"SELECT i AS id, CAST(i * 10 + {k} AS {t}) AS x FROM range(9) t(i)" for k, t in ((0, lt), (1, rt)))
        assert _items(tmp_path, left, right) == []


@pytest.mark.parametrize("left, right, want", [
    ("'k' || i", "'k' || i || ' '", {ex.TRAILING_SPACE: 8}),
    ("'k' || i", "'K' || i", {ex.CASE: 8}),
    ("'k' || i", "'K' || i || chr(9)", {ex.CASE_AND_TRAILING_SPACE: 8}),
    ("'K' || i", "CASE i % 3 WHEN 0 THEN 'K' || i || ' ' WHEN 1 THEN 'k' || i ELSE 'k' || i || ' ' END",
     {ex.TRAILING_SPACE: 3, ex.CASE: 3, ex.CASE_AND_TRAILING_SPACE: 2}),
    ("'k' || i", "'x' || i", {}),
])
def test_unmatched_keys_that_differ_in_padding_case_or_both(tmp_path, left, right, want):
    """Whether any key has upper case or padding decides which of the joins run."""
    lp, rp = (f"SELECT {k} AS id, i AS v FROM range(8) t(i)" for k in (left, right))
    for engine in ("sql", "bucket"):
        items = _items(tmp_path, lp, rp, engine=engine)
        for side in ("left", "right"):
            assert {i["kind"]: i["fits"] for i in items if i["side"] == side} == want
        assert all(i["of"] == 8 for i in items)


def test_repeated_keys_are_no_collision(tmp_path):
    left = "SELECT 'K' || i % 3 AS id, i AS v FROM range(9) t(i)"
    right = "SELECT 'z' AS id, 0 AS v UNION ALL SELECT 'Z', 1"
    items = _items(tmp_path, left, right, "--allow-duplicates")
    assert [(i["kind"], i["side"], i["fits"], i["of"]) for i in items] == [(ex.KEY_COLLISION, "right", 2, 2)]


# --- what an explanation must not do ----------------------------------------------------------


def _damaged(tmp_path):
    left = ("SELECT i AS id, 'secret' || i || 'value' AS s, TIMESTAMP '1987-06-05 04:03:02' + INTERVAL (i) DAY AS t, "
            "CAST(7654.3219 + i AS DECIMAL(12,4)) AS x, CASE WHEN i % 2 = 0 THEN '' END AS e FROM range(40) q(i)")
    right = (f"SELECT id, left(s, 5) AS s, CASE WHEN id > 9 THEN t + INTERVAL 9 HOUR ELSE t END AS t, "
             f"CAST(round(x, 1) AS DECIMAL(12,4)) AS x, CASE WHEN e IS NULL THEN '' END AS e FROM ({left})")
    return _pair(tmp_path, left, right)


@pytest.mark.parametrize("args", [[], ["--markdown"], ["--json"], ["--summary"], ["--markdown", "--summary"]])
def test_values_stay_hidden_and_the_exit_code_stays_1(tmp_path, args):
    code, out, _ = _run(*_damaged(tmp_path), "-k", "id", *args)
    flat = " ".join(out.split())
    assert code == 1
    for text in ("+9h", "truncation to 5 characters", "fit rounding", "NULL on the", "40 of 40 changed cells"):
        assert text in flat, (text, out)
    for value in ("secret", "1987", "04:03", "765"):
        assert value not in out, value


def test_markdown_lists_them_with_their_columns(tmp_path):
    _, out, _ = _run(*_damaged(tmp_path), "-k", "id", "--markdown")
    assert "**Possible explanations** (still counted as differences)" in out
    assert "- `t`: possible time zone shift of +9h (right minus left): 30 of 30 changed cells" in out


def test_equal_tables_and_schema_only_have_none(tmp_path):
    a = _parquet(tmp_path / "a.parquet", "SELECT 1 AS id, 'x' AS s")
    code, out, _ = _run(a, a, "-k", "id", "--json")
    assert code == 0 and json.loads(out)["explanations"] == {"status": "done", "items": [], "notes": []}
    assert json.loads(_run(a, a, "--schema-only", "--json")[1])["explanations"] is None


def test_no_explain(tmp_path):
    code, out, _ = _run(*_damaged(tmp_path), "-k", "id", "--no-explain")
    assert code == 1 and "possible explanations" not in out


def test_a_failure_is_reported_and_changes_nothing(tmp_path, monkeypatch):
    lp, rp = _damaged(tmp_path)
    before = json.loads(_run(lp, rp, "-k", "id", "--json")[1])

    def broken(*a, **k):
        raise duckdb.ConversionException("Could not convert 'secret1value'")

    monkeypatch.setattr(ex, "explain", broken)
    code, out, _ = _run(lp, rp, "-k", "id", "--json")
    after = json.loads(out)
    assert code == 1 and "secret1" not in out
    assert after["explanations"] == {"status": "failed", "items": [], "notes": [],
                                     "why": "DuckDB raised ConversionException"}
    assert {**after, "explanations": 0} == {**before, "explanations": 0}
    code, out, _ = _run(lp, rp, "-k", "id")
    assert code == 1 and "no explanations" in out


def test_options_that_make_cells_equal_leave_them_out(tmp_path):
    left, right = "SELECT i AS id, 'Ab' AS s FROM range(4) t(i)", "SELECT i AS id, CASE i WHEN 0 THEN 'Ab ' ELSE 'ab' END AS s FROM range(4) t(i)"
    kinds = {i["kind"]: i["fits"] for i in _items(tmp_path, left, right)}
    assert kinds == {"case": 3, "trailing_space": 1}
    kinds = {i["kind"]: (i["fits"], i["of"]) for i in _items(tmp_path, left, right, "--ignore-case")}
    assert kinds == {"trailing_space": (1, 1)}


def test_the_working_tables_are_dropped(tmp_path):
    lp, rp = _damaged(tmp_path)
    with diff(ParquetSource(lp), ParquetSource(rp), key=["id"]) as r:
        assert r.explanations.items and r.explanations is r.explanations
        names = [t for t, in r._resource.execute("SELECT table_name FROM duckdb_tables()").fetchall()]
        assert not [t for t in names if t.startswith("__lsr_")]


# --- PostgreSQL -------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def server():
    from engine_support import start_postgres

    srv, uri = start_postgres()
    yield uri


PG = {"VARCHAR": "text", "TIMESTAMP": "timestamp", "TIMESTAMP WITH TIME ZONE": "timestamptz", "DATE": "date",
      "DOUBLE": "double precision", "INTEGER": "integer"}


@pytest.mark.parametrize("sides", ["left", "right", "both"])
@pytest.mark.parametrize("seed", range(max(4, SEEDS // 4)))
def test_postgres_gives_the_same_explanations(server, tmp_path, monkeypatch, seed, sides):
    psycopg = pytest.importorskip("psycopg")
    from engine_support import pg_env

    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    types, left, right = _tables(1000 + seed)
    monkeypatch.setattr(core, "_BUCKET_ROWS", random.Random(seed).choice([1, 2, 5]))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    # types PostgreSQL has no twin for are stored in one that holds the same values
    twin = {"TIMESTAMP_NS": "TIMESTAMP", "TIMESTAMP_S": "TIMESTAMP"}
    types = {c: (twin.get(a, a), twin.get(b, b)) for c, (a, b) in types.items()}
    specs = []
    with psycopg.connect(server, autocommit=True) as conn:
        for j, (name, rows) in enumerate((("left", left), ("right", right))):
            ts = {c: t[j] for c, t in types.items()}
            if sides not in (name, "both"):
                specs.append(_parquet(tmp_path / f"{name}.parquet", _sql(rows, ts)))
                continue
            conn.execute(f"DROP TABLE IF EXISTS ex_{name}")
            pg = {c: PG.get(t, t.replace("DECIMAL", "numeric")) for c, t in ts.items()}
            conn.execute(f"CREATE TABLE ex_{name} (k text, {', '.join(f'{c} {t}' for c, t in pg.items())})")
            for r in rows:
                vals = [v.replace(tzinfo=dt.timezone.utc) if ts.get(c, "").endswith("ZONE") and v else v
                        for c, v in ((c, r[c]) for c in ("k", *ts))]
                conn.execute(f"INSERT INTO ex_{name} VALUES ({', '.join(['%s'] * len(vals))})", vals)
            specs.append(f"postgres:ex_{name}")
    _check_both_engines(specs, types, left, right, sides)


def _check_both_engines(specs, types, left, right, sides):
    """The explanations of both engines against the count in Python; ``sides`` says which are in
    a database."""
    found = {}
    for engine in ("sql", "bucket"):
        code, out, err = _run(*specs, "-k", "k", "--json", "--engine", engine)
        assert code in (0, 1), err
        j = json.loads(out)
        found[engine] = j["explanations"]
        partial = j["engine"].get("rows_compared") == "differing buckets"
        assert found[engine]["status"] == "done", found[engine]
    want = _want(types, left, right)
    sql, bucket = _got(found["sql"]["items"]), _got(found["bucket"]["items"])
    if sides != "left":  # with a database alone on the left an offset's start is looked up on the right
        assert sql == want
    assert found["sql"]["notes"] == []
    # The bucket engine leaves equal buckets in the database, and says what that hides.
    # (`partial`: of the bucket engine's run. It reads every row when it cannot fingerprint.)
    whole = {"left": sides == "right" or not partial, "right": sides == "left" or not partial}
    for k, v in sql.items():
        kind, _, side = k
        if kind == ex.KEY_COLLISION and not whole[side]:
            assert bucket.get(k, (0,))[0] <= v[0]
            assert any("only among the rows read" in n for n in found["bucket"]["notes"])
        elif kind == ex.TIME_SHIFT and sides == "both" and partial:
            assert bucket[k][:2] == v[:2] and bucket[k][2]["rows_before"] is None
            assert any("was not looked for" in n for n in found["bucket"]["notes"])
        else:
            assert bucket[k] == v, k
    assert set(bucket) <= set(sql)


@pytest.mark.parametrize("args", [[], ["--markdown"], ["--json"], ["--markdown", "--summary"]])
def test_what_was_not_looked_for_is_said_in_every_output(server, tmp_path, monkeypatch, args):
    psycopg = pytest.importorskip("psycopg")
    from engine_support import pg_env

    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1)
    with psycopg.connect(server, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS ex_note")
        conn.execute("CREATE TABLE ex_note AS SELECT 'k' || i AS id, 1 AS v FROM generate_series(1, 50) i")
        conn.execute("INSERT INTO ex_note VALUES ('K7', 1)")
    rp = _parquet(tmp_path / "r.parquet", "SELECT 'k' || i AS id, 1 AS v FROM range(1, 51) t(i)")
    said = "only among the rows read from the database"
    code, out, _ = _run("postgres:ex_note", rp, "-k", "id", *args)
    assert code == 1 and said in " ".join(out.split())
    code, out, _ = _run("postgres:ex_note", rp, "-k", "id", *args, "--engine", "sql")
    assert code == 1 and said not in " ".join(out.split()) and "warning" in out
