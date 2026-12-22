# SPDX-License-Identifier: Apache-2.0
"""Draw the README number cards and the local scaling chart, light + dark.

Every number is read from docs/assets/data/local-measurements.json, which
measure_local.py writes on one ordinary PC. Nothing here is typed by hand: re-measure,
re-run this, and the pictures follow.

    python docs/assets/scripts/measure_local.py   # -> docs/assets/data/local-measurements.json
    python docs/assets/scripts/make_cards.py      # -> docs/assets/cards-{light,dark}.svg
                                                  #    docs/assets/scaling-{light,dark}.svg
"""

from __future__ import annotations

import json
from pathlib import Path

from _svgtext import text
from palette import DARK, LIGHT

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs" / "assets"
DATA = OUT / "data" / "local-measurements.json"


def human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit in ("B", "KB") else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


def rows_label(n: int) -> str:
    return f"{n // 1_000_000}M" if n >= 1_000_000 else f"{n // 1000}k"


def card_values(d: dict) -> list[tuple[str, str, str, str]]:
    """(big value, label, detail, colour role) for each card."""
    pq = {r["rows"]: r for r in d["scaling"] if r["format"] == "parquet-parquet"}
    one = pq[1_000_000]
    pv = d["preview"]
    cards = [
        (f"{one['wall_s']:.1f} s", "to compare 1M rows", "per side · whole CLI run", "teal"),
        (f"{pv['command_s'] * 1000:.0f} ms", "Iceberg --preview",
         f"{human_bytes(pv['read_bytes'])} read of {human_bytes(pv['data_bytes'])}", "teal"),
    ]
    t = d.get("tests")
    if t:
        failed = t.get("failed", 0) + t.get("error", 0)
        cards.append((f"{t.get('passed', 0)}", "tests passed",
                      f"{failed} failing on this PC" if failed else "full suite, this commit",
                      "amber" if failed else "green"))
    cards.append(("0", "servers to run", "one process, no cluster", "ink"))
    return cards


def cards_svg(d: dict, c: dict, theme: str) -> str:
    cards = card_values(d)
    w, h, gap = 1000, 150, 16
    cw = (w - gap * (len(cards) - 1)) / len(cards)
    p = []
    for i, (big, label, detail, role) in enumerate(cards):
        x = i * (cw + gap)
        p.append(f'<rect x="{x + 1:.1f}" y="1" width="{cw - 2:.1f}" height="{h - 2}" rx="14" fill="{c["panel"]}" '
                 f'stroke="{c["line"]}" stroke-width="1.5"/>')
        p.append(f'<rect x="{x + 1:.1f}" y="1" width="5" height="{h - 2}" rx="2.5" fill="{c[role]}"/>')
        p.append(text(big, x + 26, 66, c[role] if role != "ink" else c["ink"], size=46, weight=700, tracking=-1))
        p.append(text(label, x + 26, 98, c["ink"], size=17, weight=600))
        p.append(text(detail, x + 26, 124, c["muted"], key="mono", size=12.5))
    m = d["machine"]
    title = "; ".join(f"{a} {b}, {cc}" for a, b, cc, _ in cards)
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
            f'aria-labelledby="t"><title id="t">Measured on {m["cpu"]}: {title}</title>' + "".join(p) + "</svg>\n")


def scaling_svg(d: dict, c: dict, theme: str) -> str:
    pq = sorted((r for r in d["scaling"] if r["format"] == "parquet-parquet"), key=lambda r: r["rows"])
    delta = [r for r in d["scaling"] if r["format"] == "parquet-delta"]
    W, H = 1000, 430
    p = [f'<rect width="{W}" height="{H}" rx="14" fill="{c["panel"]}" stroke="{c["line"]}" stroke-width="1.2"/>']

    def panel(x0, title, key, unit, fmt):
        pw, ph, top = 420, 200, 74
        vmax = max(r[key] for r in pq) * 1.15
        nmax = pq[-1]["rows"]
        p.append(text(title, x0, 44, c["ink"], size=17, weight=600))
        for k in range(5):  # grid
            yy = top + ph - ph * k / 4
            p.append(f'<line x1="{x0}" y1="{yy:.1f}" x2="{x0 + pw}" y2="{yy:.1f}" stroke="{c["line"]}" stroke-width="1"/>')
            p.append(text(fmt(vmax * k / 4), x0 - 8, yy + 4, c["muted"], key="mono", size=11, anchor="end"))
        pts = []
        for r in pq:
            px = x0 + pw * r["rows"] / nmax
            py = top + ph - ph * r[key] / vmax
            pts.append((px, py, r))
        p.append('<polyline fill="none" stroke="{}" stroke-width="2.5" points="{}"/>'.format(
            c["teal"], " ".join(f"{a:.1f},{b:.1f}" for a, b, _ in pts)))
        for px, py, r in pts:
            p.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="5" fill="{c["teal"]}"/>')
            if r["rows"] >= 3_000_000:  # small sizes crowd the corner; the table lists every value
                last = r is pq[-1]
                p.append(text(fmt(r[key]) + unit, px - 6 if last else px + 10, py - 12 if last else py + 18, c["ink"],
                              key="mono", size=12.5, weight=600, anchor="end" if last else "start"))
            p.append(text(rows_label(r["rows"]), px, top + ph + 20, c["muted"], key="mono", size=12, anchor="middle"))
        p.append(text("rows per side", x0 + pw, top + ph + 40, c["muted"], size=12, anchor="end"))

    panel(70, "Wall time, whole CLI run", "wall_s", " s", lambda v: f"{v:.1f}")
    panel(560, "Peak memory of the process", "peak_rss_mb", " MB", lambda v: f"{v:,.0f}")

    # phases of the largest run
    ph = d["phases"]
    parts = [("start-up + imports", ph["imports_s"], c["muted"]), ("diff(): read, join, counts", ph["diff_s"], c["teal"]),
             ("fetch + print changed rows", ph["render_s"], c["amber_fill"])]
    total = sum(v for _, v, _ in parts)
    y = 350
    p.append(text(f"Where the {rows_label(ph['rows'])}-row run spends its {total:.1f} s (Python API, median)", 70, y - 18,
                  c["ink"], size=15, weight=600))
    x, bw = 70.0, 860
    for label, v, col in parts:
        w = max(2.0, bw * v / total)
        p.append(f'<rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="22" fill="{col}"/>')
        x += w
    x = 70.0
    lx = 70.0
    for label, v, col in parts:
        p.append(f'<rect x="{lx:.1f}" y="{y + 36}" width="12" height="12" rx="2" fill="{col}"/>')
        s = f"{label} {v:.2f} s"
        p.append(text(s, lx + 18, y + 47, c["ink"], size=13))
        lx += 30 + len(s) * 7.4
    alt = ("Measured scaling: " + ", ".join(f"{rows_label(r['rows'])} rows {r['wall_s']:.1f} s and {r['peak_rss_mb']:,.0f} MB"
                                            for r in pq)
           + f". At {rows_label(ph['rows'])} rows: imports {ph['imports_s']:.2f} s, diff {ph['diff_s']:.2f} s, "
             f"printing {ph['render_s']:.2f} s.")
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
            f'aria-labelledby="t"><title id="t">{alt}</title>' + "".join(p) + "</svg>\n")


def main() -> None:
    d = json.loads(DATA.read_text(encoding="utf-8"))
    for theme, c in (("light", LIGHT), ("dark", DARK)):
        (OUT / f"cards-{theme}.svg").write_text(cards_svg(d, c, theme), encoding="utf-8")
        (OUT / f"scaling-{theme}.svg").write_text(scaling_svg(d, c, theme), encoding="utf-8")
    m = d["machine"]
    print(f"{m['cpu']} · {m['ram_gb']} GB · {m['os']} · Python {m['python']} · lake-sift {m['lake_sift']} @ {m['commit']}")


if __name__ == "__main__":
    main()
