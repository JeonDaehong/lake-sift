# SPDX-License-Identifier: Apache-2.0
"""Draw "how it works" for the engine that ships today (0.6.x), light + dark.

Each box names what src/lakesift actually does: sources/ read only the key and the
compared columns, core.py runs DuckDB SQL (key checks, ANTI JOIN for rows on one side,
JOIN + IS DISTINCT FROM for changed cells), counts first, then streams rows to render/.

    python docs/assets/scripts/make_diagram.py   # -> docs/assets/how-it-works-{light,dark}.svg
"""

from __future__ import annotations

from pathlib import Path

from _svgtext import text
from palette import DARK, LIGHT

OUT = Path(__file__).resolve().parents[1]
W, H = 1200, 430


def card(c, x, y, w, h, title, lines, accent=None, mono_from=None):
    p = [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{c["panel"]}" '
        f'stroke="{accent or c["line"]}" stroke-width="{2 if accent else 1.3}"/>'
    ]
    p.append(text(title, x + 18, y + 32, c["ink"], size=18, weight=700))
    yy = y + 60
    for i, ln in enumerate(lines):
        mono = mono_from is not None and i >= mono_from
        p.append(text(ln, x + 18, yy, c["muted"], key="mono" if mono else "display", size=14 if not mono else 13,
                      weight=500))
        yy += 23
    return p


def arrow(c, x1, y1, x2, y2, col=None):
    col = col or c["teal"]
    return (
        f'<path d="M{x1} {y1} C{(x1 + x2) / 2} {y1} {(x1 + x2) / 2} {y2} {x2 - 8} {y2}" fill="none" '
        f'stroke="{col}" stroke-width="2"/>'
        f'<path d="M{x2 - 9} {y2 - 5} L{x2} {y2} L{x2 - 9} {y2 + 5} Z" fill="{col}"/>'
    )


def diagram(c: dict) -> str:
    p = [f'<rect width="{W}" height="{H}" rx="16" fill="{c["bg"]}"/>']
    # step numbers
    for i, (x, label) in enumerate([(32, "1  name two sides"), (300, "2  read"), (590, "3  compare in DuckDB"), (920, "4  report")]):
        p.append(text(label, x, 40, c["teal"], key="mono", size=14, weight=700))

    p += card(c, 32, 60, 230, 120, "left", ["orders.parquet", "s3://…/*.parquet"], mono_from=0)
    p += card(c, 32, 200, 230, 120, "right", ["iceberg:prod/orders@1042", "delta:/data/sales@12"], mono_from=0)
    p.append(text("Parquet · Iceberg snapshot · Delta version", 32, 350, c["muted"], size=13))
    p.append(text("mix freely", 32, 370, c["muted"], size=13))

    p += card(c, 300, 60, 250, 260, "Source adapters", [
        "Only the key + compared",
        "columns are read",
        "(--columns / --exclude).",
        "Parquet: scanned in place.",
        "Iceberg / Delta: PyIceberg /",
        "delta-rs → Arrow → DuckDB.",
        "Schemas come from metadata.",
    ])
    p.append(arrow(c, 262, 120, 300, 150))
    p.append(arrow(c, 262, 260, 300, 230))

    p += card(c, 590, 60, 290, 260, "DuckDB SQL, single node", [
        "key NULL or duplicated → exit 2",
        "rows on one side → ANTI JOIN",
        "same key → JOIN, then per column",
        "  IS DISTINCT FROM (NULL = NULL)",
        "optional --tolerance, -i",
        "counts first, rows streamed",
    ], accent=c["teal"], mono_from=0)
    p.append(arrow(c, 550, 190, 590, 190))

    p += card(c, 920, 60, 248, 260, "Readable answer", [
        "- removed row",
        "+ added row",
        "~ [key] col: old → new",
        "terminal · JSON · Markdown",
        "exit 0 same · 1 differs",
        "     2 could not compare",
    ], mono_from=0)
    p.append(arrow(c, 880, 190, 920, 190))

    # the metadata-only lane
    p.append(
        f'<rect x="300" y="350" width="868" height="56" rx="12" fill="none" stroke="{c["faint"]}" '
        f'stroke-width="1.5" stroke-dasharray="6 6"/>'
    )
    p.append(text("--preview", 320, 384, c["amber"], key="mono", size=15, weight=700))
    p.append(text("Iceberg only: reads manifests, no data files. Shared files are provably identical, so it bounds",
                  420, 376, c["muted"], size=13))
    p.append(text("what a full diff could find and what it would cost to read.", 420, 395, c["muted"], size=13))

    title = "How lake-sift works today: two sources, read by adapters, compared with DuckDB SQL, reported as rows and an exit code"
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
        f'aria-labelledby="ht"><title id="ht">{title}</title>' + "".join(p) + "</svg>\n"
    )


def main() -> None:
    for theme, c in (("light", LIGHT), ("dark", DARK)):
        path = OUT / f"how-it-works-{theme}.svg"
        path.write_text(diagram(c), encoding="utf-8")
        print(path)


if __name__ == "__main__":
    main()
