"""Shared helpers for the bucket-engine tests: an embedded Postgres and a brute-force reference."""

from __future__ import annotations

import collections
import tempfile

import pytest

from lakesift.engine import normalize as n


def start_postgres():
    """An embedded Postgres (pgserver) URI, or skip the test when it is not available.

    LAKESIFT_TEST_PG_URI names another server instead (e.g. another PostgreSQL version); the
    tests create and drop their own tables in it, so give each test run its own database."""
    import os

    uri = os.environ.get("LAKESIFT_TEST_PG_URI")
    if uri:
        pytest.importorskip("psycopg")
        return None, uri
    pgserver = pytest.importorskip("pgserver")
    pytest.importorskip("psycopg")
    srv = pgserver.get_server(tempfile.mkdtemp(prefix="lakesift-pg-"), cleanup_mode="stop")
    return srv, srv.get_uri()


def brute_force(left_rows, right_rows, key_idx, col_idx, key_modes_l, key_modes_r, col_modes_l,
                col_modes_r, allow_duplicates=False):
    """Full comparison in Python with the reference normalization.

    Returns (removed, added, changed) as multisets keyed exactly like the engine's DiffItems:
    removed/added: Counter of (key, row) ; changed: dict key -> tuple((col_pos, l, r)).
    """

    def canon_row(row, kmodes, cmodes):
        k = tuple(n.canonical_text(row[i], m) for i, m in zip(key_idx, kmodes))
        c = tuple(n.canonical_text(row[i], m) for i, m in zip(col_idx, cmodes))
        return k, c

    lc = [canon_row(r, key_modes_l, col_modes_l) for r in left_rows]
    rc = [canon_row(r, key_modes_r, col_modes_r) for r in right_rows]
    lkeys = collections.Counter(k for k, _ in lc)
    rkeys = collections.Counter(k for k, _ in rc)
    removed, added = collections.Counter(), collections.Counter()
    changed = {}
    if allow_duplicates:
        dup = {k for k, v in lkeys.items() if v > 1} | {k for k, v in rkeys.items() if v > 1}
        lm = collections.Counter((k, c) for k, c in lc if k in dup)
        rm = collections.Counter((k, c) for k, c in rc if k in dup)
        removed.update(lm - rm)
        added.update(rm - lm)
        lc = [(k, c) for k, c in lc if k not in dup]
        rc = [(k, c) for k, c in rc if k not in dup]
    lmap, rmap = dict(lc), dict(rc)
    for k, c in lmap.items():
        if k not in rmap:
            removed[(k, c)] += 1
        elif rmap[k] != c:
            changed[k] = tuple((i, a, b) for i, (a, b) in enumerate(zip(c, rmap[k])) if a != b)
    for k, c in rmap.items():
        if k not in lmap:
            added[(k, c)] += 1
    return removed, added, changed


def engine_sets(result, col_names):
    removed = collections.Counter((d.key, d.detail) for d in result.diffs if d.kind == "removed")
    added = collections.Counter((d.key, d.detail) for d in result.diffs if d.kind == "added")
    pos = {c: i for i, c in enumerate(col_names)}
    changed = {d.key: tuple((pos[c], a, b) for c, a, b in d.detail)
               for d in result.diffs if d.kind == "changed"}
    return removed, added, changed


def pg_env(uri: str) -> dict[str, str]:
    """The libpq environment variables that reach the server behind ``uri`` (no password: the
    test server trusts local connections)."""
    from psycopg.conninfo import conninfo_to_dict

    d = conninfo_to_dict(uri)
    names = {"host": "PGHOST", "port": "PGPORT", "dbname": "PGDATABASE", "user": "PGUSER"}
    return {env: str(d[k]) for k, env in names.items() if d.get(k)}
