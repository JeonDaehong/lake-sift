# SPDX-License-Identifier: Apache-2.0
"""Draw the benchmark chart from the measured results, light + dark.

Every number comes from bench/reladiff_baseline/results/results.jsonl (measured on
2026-12-22, see bench/reladiff_baseline/README.md). The new lake-sift engine has no result yet:
its rows are drawn as empty, dashed slots and say so. When it is measured, add its
records to results.jsonl with tool = "lake-sift-engine" and re-run this script.

    python docs/assets/scripts/make_charts.py   # -> docs/assets/bench-{light,dark}.svg
"""

from __future__ import annotations

import json
from pathlib import Path

from _svgtext import text
from palette import DARK, LIGHT

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs" / "assets"
RESULTS = ROOT / "bench" / "reladiff_baseline" / "results" / "results.jsonl"

N = 10_000_000
SCENARIOS = [
    ("zero", "Identical tables"),
    ("few", "20 keys differ"),
    ("many", "1% of rows differ, scattered (100,040 keys)"),
]
# (match, label, colour role). Validated with the dataviz palette checker on each surface.
SERIES = [
    (lambda r: r["tool"] == "reladiff-0.6.0-hashdiff" and r.get("threads") == 8 and r.get("pgtz") == "UTC",
     "reladiff 0.6.0 (8 threads)", "s1"),
    (lambda r: r["tool"] == "duckdb-postgres-scanner-pull", "Pull everything + DuckDB join", "s2"),
    (lambda r: r["tool"] == "lake-sift-engine", "lake-sift new engine", "s3"),
]
MEMORY = [
    (lambda r: r["tool"] == "reladiff-0.6.0-hashdiff" and r.get("threads") == 8 and r.get("pgtz") == "UTC",
     "reladiff 0.6.0 (8 threads)", "s1"),
    (lambda r: r["tool"] == "duckdb-postgres-scanner-pull", "Pull everything + DuckDB join", "s2"),
    (lambda r: r["tool"] == "lake-sift-0.6.0-parquet", "lake-sift 0.6.0 (Parquet export)", "ink"),
    (lambda r: r["tool"] == "lake-sift-engine", "lake-sift new engine", "s3"),
]
SERIES_COL = {
    "light": {"s1": "#7C5CC4", "s2": "#00938F"},
    "dark": {"s1": "#9F86E8", "s2": "#2AA3A0"},
}

W = 960
LABEL_X, BAR_X, BAR_MAX = 36, 330, 520
BAR_H, ROW = 20, 30


def load() -> list[dict]:
    return [json.loads(line) for line in RESULTS.read_text(encoding="utf-8").splitlines() if line.strip()]


def pick(rows, match, scenario):
    hits = [r for r in rows if match(r) and r.get("n") == N and r.get("scenario") == scenario and r.get("wall_s")]
    return hits[-1] if hits else None


def bars(c, col, rows, y, title, series, scenario, field, unit, vmax, fmt):
    p = [text(title, LABEL_X, y, c["ink"], size=17, weight=600)]
    y += 14
    for match, label, role in series:
        r = pick(rows, match, scenario)
        p.append(text(label, LABEL_X, y + 15, c["muted"], size=14, weight=500))
        if r is None:  # not measured: an empty slot, never a made-up bar
            p.append(
                f'<rect x="{BAR_X}" y="{y}" width="{BAR_MAX}" height="{BAR_H}" rx="4" fill="none" '
                f'stroke="{c["faint"]}" stroke-width="1.5" stroke-dasharray="5 5"/>'
            )
            p.append(text("not measured yet", BAR_X + 12, y + 15, c["muted"], key="mono", size=13))
        else:
            v = r[field]
            w = max(3.0, BAR_MAX * v / vmax)
            fill = col.get(role, c["ink"])
            p.append(f'<rect x="{BAR_X}" y="{y}" width="{w:.1f}" height="{BAR_H}" rx="4" fill="{fill}"/>')
            p.append(text(fmt(v) + unit, BAR_X + w + 10, y + 15, c["ink"], key="mono", size=14, weight=600))
            if field == "wall_s" and role == "s2":
                # the fastest bar ran with no network in between; say so next to it
                p.append(text(f"fastest here: same host, no network · {r['peak_rss_mb']:,.0f} MB peak",
                              BAR_X + w + 70, y + 15, c["muted"], size=13))
        y += ROW
    return p, y


def chart(c: dict, theme: str, rows: list[dict]) -> str:
    col = SERIES_COL[theme]
    p: list[str] = []
    y = 46
    p.append(text("Time to compare two 10,000,000-row PostgreSQL tables", LABEL_X, y, c["ink"], size=21, weight=700))
    y += 24
    p.append(text("wall-clock seconds, lower is better", LABEL_X, y, c["muted"], size=14))
    y += 38
    for scenario, title in SCENARIOS:
        out, y = bars(c, col, rows, y, title, SERIES, scenario, "wall_s", " s", 50, lambda v: f"{v:.1f}")
        p.extend(out)
        y += 22

    y += 10
    p.append(f'<line x1="{LABEL_X}" y1="{y}" x2="{W - 36}" y2="{y}" stroke="{c["line"]}" stroke-width="1"/>')
    y += 40
    p.append(text("Peak client memory, 1% scattered case", LABEL_X, y, c["ink"], size=21, weight=700))
    y += 24
    p.append(text("MB, lower is better. lake-sift 0.6.0 read the same data exported to Parquet.", LABEL_X, y, c["muted"], size=14))
    y += 24
    out, y = bars(c, col, rows, y, "", MEMORY, "many", "peak_rss_mb", " MB", 4000, lambda v: f"{v:,.0f}")
    p.extend(out)
    y += 18
    for line in (
        "PostgreSQL 16, both tables on one EC2 m7i.2xlarge (8 vCPU, 32 GB), client on the same host over a unix",
        "socket (no network). 7 columns, ~1.37 GB per table. Measured 2026-12-22. Raw data and scripts:",
        "bench/reladiff_baseline/  ·  chart: docs/assets/scripts/make_charts.py",
    ):
        p.append(text(line, LABEL_X, y, c["muted"], size=13))
        y += 19
    h = y + 14
    title = "Benchmark: time and memory to compare two 10M-row PostgreSQL tables"
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {h}" width="{W}" height="{h}" role="img" '
        f'aria-labelledby="bt"><title id="bt">{title}</title>'
        f'<rect width="{W}" height="{h}" rx="14" fill="{c["panel"]}" stroke="{c["line"]}"/>' + "".join(p) + "</svg>\n"
    )


def main() -> None:
    rows = load()
    for theme, c in (("light", LIGHT), ("dark", DARK)):
        path = OUT / f"bench-{theme}.svg"
        path.write_text(chart(c, theme, rows), encoding="utf-8")
        print(path)
    # print the values used, so they can be checked against bench/reladiff_baseline/README.md
    for scenario, _ in SCENARIOS:
        for match, label, _ in SERIES:
            r = pick(rows, match, scenario)
            print(f"{scenario:5} {label:34} {r['wall_s'] if r else '-'} s  {r['peak_rss_mb'] if r else ''} MB")
    r = pick(rows, MEMORY[2][0], "many")
    print("many  lake-sift 0.6.0 parquet", r["wall_s"], "s", r["peak_rss_mb"], "MB")


if __name__ == "__main__":
    main()
