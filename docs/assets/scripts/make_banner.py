# SPDX-License-Identifier: Apache-2.0
"""Draw the README banner (light + dark): two tables pass through a sieve, the rows that
match fall away, and only the rows that differ are left, written the way the CLI writes
them.

    python docs/assets/scripts/make_banner.py
    # writes docs/assets/banner-{light,dark}.svg and the phone-width banner-compact-{light,dark}.svg
    python docs/assets/scripts/make_banner.py --copy why   # wording for when "why" ships
"""

from __future__ import annotations

from pathlib import Path

from _svgtext import measure, text
from palette import DARK, LIGHT

OUT = Path(__file__).resolve().parents[1]
W, H = 1280, 470

# Banner wording. "now" says only what ships today (Parquet, Iceberg and Delta; rows and
# cells, no cause analysis). "why" is kept for the day lake-sift explains *why* rows differ
# and reads more than lakehouse formats: `python make_banner.py --copy why`.
COPY = {
    "now": {
        "tagline": ("Validate Parquet, Iceberg and Delta", "migrations in one command."),
        "subline": "See exactly which rows and cells differ.",
        "title": "lake-sift: validate Parquet, Iceberg and Delta migrations in one command. "
        "See exactly which rows and cells differ.",
    },
    "why": {
        "tagline": ("Validate a migration in one command,", "not a pile of hand-written queries."),
        "subline": "See which rows differ, and why.",
        "title": "lake-sift: validate a migration in one command. See which rows differ, and why.",
    },
}
TAGLINE = COPY["now"]["tagline"]
SUBLINE = COPY["now"]["subline"]
TITLE = COPY["now"]["title"]
FORMATS = ("Parquet", "Iceberg", "Delta")

# Rows on each side: (id, state). None = no row with this key on that side.
LEFT_ROWS = [(1, "same"), (2, "same"), (3, "changed"), (4, "same"), (5, "removed"), (6, "same"), (None, "added")]
RIGHT_ROWS = [(1, "same"), (2, "same"), (3, "changed"), (4, "same"), (None, "removed"), (6, "same"), (8, "added")]
# Value-bar lengths per row, so the rows don't look cloned.
BARS = [(46, 30), (38, 40), (44, 34), (30, 46), (42, 28), (36, 38), (40, 32)]


def mark(c: dict, x: float, y: float, s: float = 1.0) -> str:
    """The lake-sift mark: a round sieve holding four rows; one row is caught, offset in amber."""
    r = 30 * s
    cx, cy = x + r, y + r
    lines = []
    for i, (dx, w, col) in enumerate(
        [(-14, 28, c["teal"]), (-18, 36, c["teal"]), (-8, 30, c["amber_fill"]), (-16, 32, c["teal"])]
    ):
        ly = cy - 13 * s + i * 8.7 * s
        lines.append(
            f'<line x1="{cx + dx * s:.1f}" y1="{ly:.1f}" x2="{cx + (dx + w) * s:.1f}" y2="{ly:.1f}" '
            f'stroke="{col}" stroke-width="{4.2 * s:.1f}" stroke-linecap="round"/>'
        )
    return (
        f'<circle cx="{cx}" cy="{cy}" r="{r - 2.5 * s:.1f}" fill="none" stroke="{c["ink"]}" stroke-width="{4.5 * s:.1f}"/>'
        + "".join(lines)
    )


def fit(t: str, key: str, size: float, weight: int, max_w: float) -> float:
    while measure(t, key, size, weight) > max_w:
        size -= 0.5
    return size


def row(c: dict, x: float, y: float, rid, state: str, side: str, bars) -> tuple[str, str]:
    """(base drawing, amber overlay). The overlay is what the sieve adds when it catches a row."""
    w, h = 170, 26
    if rid is None:  # this key is missing on this side
        return (
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="none" '
            f'stroke="{c["faint"]}" stroke-width="1.5" stroke-dasharray="4 4"/>'
        ), ""
    hot = state != "same"
    base = [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="{c["panel"]}" '
        f'stroke="{c["line"]}" stroke-width="1.2"/>',
        text(f"id {rid}", x + 10, y + 18, c["ink"] if hot else c["muted"], key="mono", size=13, weight=600),
    ]
    # one value cell ("amount"), as in the residue below
    b1, b2 = bars
    base.append(f'<rect x="{x + 62}" y="{y + 10}" width="{b1 + b2}" height="6" rx="3" fill="{c["faint"]}"/>')
    over = []
    if hot:
        over.append(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="none" '
            f'stroke="{c["amber_fill"]}" stroke-width="1.8"/>'
        )
        if state == "changed" and side == "right":
            over.append(f'<rect x="{x + 62}" y="{y + 10}" width="{b1 + b2}" height="6" rx="3" fill="{c["amber_fill"]}"/>')
    return "".join(base), "".join(over)


# ---- motion -------------------------------------------------------------------
# One 9-second loop: a scan line runs down the sieve; as it passes each row, matching rows
# fade and differing rows light up; then the residue is printed line by line. The resting
# drawing (no animation) is the final frame, so `prefers-reduced-motion`, a static renderer
# or a screenshot all show the full result.
LOOP_S = 9.0


def _row_t(i: int) -> int:
    return 12 + i * 5  # % of the loop at which the scan line reaches row i


def _res_t(j: int) -> int:
    return 52 + j * 7


def motion_css(n_rows: int, n_res: int, scan_px: float) -> str:
    css = [
        f".fade{{opacity:.5;animation:{LOOP_S}s linear infinite both}}",
        f".pop,.res{{animation:{LOOP_S}s linear infinite both}}",
        f".scan{{opacity:0;animation:scan {LOOP_S}s linear infinite both}}",
        ".flow{animation:flow 1.4s linear infinite}",
        "@keyframes flow{to{stroke-dashoffset:-14}}",
        f"@keyframes scan{{0%,10%{{opacity:0;transform:translateY(0)}}12%{{opacity:1}}"
        f"{_row_t(n_rows - 1) + 3}%{{opacity:1;transform:translateY({scan_px:.0f}px)}}"
        f"{_row_t(n_rows - 1) + 6}%,100%{{opacity:0;transform:translateY({scan_px:.0f}px)}}}}",
    ]
    for i in range(n_rows):
        t = _row_t(i)
        css.append(f".fade.r{i}{{animation-name:f{i}}}.pop.r{i}{{animation-name:p{i}}}")
        css.append(f"@keyframes f{i}{{0%,{t}%{{opacity:1}}{t + 4}%,92%{{opacity:.5}}100%{{opacity:1}}}}")
        css.append(f"@keyframes p{i}{{0%,{t}%{{opacity:0}}{t + 3}%,92%{{opacity:1}}100%{{opacity:0}}}}")
    for j in range(n_res):
        t = _res_t(j)
        css.append(f".res.j{j}{{animation-name:q{j}}}")
        css.append(f"@keyframes q{j}{{0%,{t}%{{opacity:0}}{t + 2}%,92%{{opacity:1}}100%{{opacity:0}}}}")
    css.append("@media (prefers-reduced-motion:reduce){.fade,.pop,.res,.scan,.flow{animation:none}}")
    return "<style>" + "".join(css) + "</style>"


def banner(c: dict, theme: str) -> str:
    p: list[str] = []
    p.append(f'<rect width="{W}" height="{H}" rx="18" fill="{c["bg"]}"/>')

    # ---- left: identity -------------------------------------------------
    p.append(mark(c, 72, 80, 1.15))
    p.append(text("lake-sift", 158, 136, c["ink"], size=74, weight=700, tracking=-1.5))
    ts = min(fit(TAGLINE[0], "display", 33, 500, 540), fit(TAGLINE[1], "display", 33, 500, 540))
    p.append(text(TAGLINE[0], 74, 216, c["ink"], size=ts, weight=500))
    p.append(text(TAGLINE[1], 74, 258, c["ink"], size=ts, weight=500))
    p.append(text(SUBLINE, 74, 312, c["teal"], size=ts * 0.86, weight=600))
    cx = 74
    for f in FORMATS:
        tw = measure(f, "mono", 16, 500)
        p.append(
            f'<rect x="{cx}" y="352" width="{tw + 28:.1f}" height="34" rx="17" fill="none" '
            f'stroke="{c["line"]}" stroke-width="1.5"/>'
        )
        p.append(text(f, cx + 14, 374, c["muted"], key="mono", size=16, weight=500))
        cx += tw + 40
    p.append(text("today · more on the roadmap", cx + 4, 374, c["muted"], key="mono", size=14))

    # ---- right: two tables through a sieve ------------------------------
    ax, bx, mx = 690, 1036, 948
    top, step = 96, 34
    p.append(text("orders.parquet", ax, 80, c["muted"], key="mono", size=14, weight=500))
    p.append(text("delta:orders@12", bx, 80, c["muted"], key="mono", size=14, weight=500))
    # the sieve: a column of mesh holes
    for i in range(0, 31):
        yy = 90 + i * 8
        p.append(f'<circle cx="{mx}" cy="{yy}" r="2" fill="{c["teal"]}" opacity="0.6"/>')
    p.append(f'<line x1="{mx - 9}" y1="84" x2="{mx - 9}" y2="336" stroke="{c["teal"]}" stroke-width="2" opacity="0.5"/>')
    p.append(f'<line x1="{mx + 9}" y1="84" x2="{mx + 9}" y2="336" stroke="{c["teal"]}" stroke-width="2" opacity="0.5"/>')

    # the scan line that runs down the sieve
    p.append(f'<rect class="scan" x="{mx - 16}" y="{top - 4}" width="32" height="8" rx="4" fill="{c["teal"]}"/>')
    for i, ((lid, state), (rid, _)) in enumerate(zip(LEFT_ROWS, RIGHT_ROWS)):
        y = top + i * step
        cy = y + 13
        hot = state != "same"
        lb, lo = row(c, ax, y, lid, state, "left", BARS[i])
        rb, ro = row(c, bx, y, rid, state, "right", BARS[i])
        if hot:
            p.append(lb + rb)
            # caught by the sieve: amber outline, connectors and a knot appear
            over = [lo, ro]
            if lid is not None:
                over.append(f'<path d="M{ax + 170} {cy} H{mx - 14}" stroke="{c["amber_fill"]}" stroke-width="2"/>')
            if rid is not None:
                over.append(f'<path d="M{mx + 14} {cy} H{bx}" stroke="{c["amber_fill"]}" stroke-width="2"/>')
            over.append(f'<circle cx="{mx}" cy="{cy}" r="7" fill="{c["amber_fill"]}"/>')
            p.append(f'<g class="pop r{i}">' + "".join(over) + "</g>")
        else:
            # matching rows flow straight through the sieve and fade out
            p.append(
                f'<g class="fade r{i}"><path class="flow" d="M{ax + 170} {cy} H{bx}" stroke="{c["faint"]}" '
                f'stroke-width="1.5" stroke-dasharray="2 5"/>{lb}{rb}</g>'
            )

    # residue: what the CLI prints for exactly these rows
    p.append(
        f'<rect x="{ax}" y="352" width="{bx + 170 - ax}" height="96" rx="10" fill="{c["panel"]}" '
        f'stroke="{c["line"]}" stroke-width="1.2"/>'
    )
    lines = [
        ("-", "id=5, amount=8.5", c["red"]),
        ("+", "id=8, amount=12.0", c["green"]),
        ("~", "[id=3] amount: 19.9 → 21.9", c["amber"]),
    ]
    for j, (sym, body, col) in enumerate(lines):
        yy = 380 + j * 26
        p.append(
            f'<g class="res j{j}">'
            + text(sym, ax + 18, yy, col, key="mono", size=16, weight=700)
            + text(body, ax + 40, yy, c["ink"], key="mono", size=16, weight=500)
            + "</g>"
        )
    p.append(f'<g class="res j0">' + text("only these remain", bx + 170 - 16, 380, c["muted"], key="mono", size=13,
                                            anchor="end") + "</g>")
    p.insert(1, motion_css(len(LEFT_ROWS), len(lines), (len(LEFT_ROWS) - 1) * step + 13 + 4))

    title = TITLE
    desc = (
        "Two tables, orders.parquet and delta:orders@12, pass through a sieve. Matching rows fade "
        "out; three rows are caught: id 3 changed, id 5 removed, id 8 added."
    )
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
        f'role="img" aria-labelledby="t d">'
        f'<title id="t">{title}</title><desc id="d">{desc}</desc>' + "".join(p) + "</svg>\n"
    )


def banner_compact(c: dict) -> str:
    """Stacked variant for phone-width screens: identity, tagline, and the residue only."""
    cw, ch = 760, 540
    p: list[str] = [f'<rect width="{cw}" height="{ch}" rx="18" fill="{c["bg"]}"/>']
    p.append(mark(c, 48, 46, 1.05))
    p.append(text("lake-sift", 126, 101, c["ink"], size=64, weight=700, tracking=-1.2))
    ts = min(fit(TAGLINE[0], "display", 36, 500, 664), fit(TAGLINE[1], "display", 36, 500, 664))
    p.append(text(TAGLINE[0], 50, 182, c["ink"], size=ts, weight=500))
    p.append(text(TAGLINE[1], 50, 228, c["ink"], size=ts, weight=500))
    p.append(text(SUBLINE, 50, 284, c["teal"], size=ts * 0.86, weight=600))
    p.append(
        f'<rect x="48" y="312" width="664" height="132" rx="12" fill="{c["panel"]}" '
        f'stroke="{c["line"]}" stroke-width="1.2"/>'
    )
    lines = [
        ("-", "id=5, amount=8.5", c["red"]),
        ("+", "id=8, amount=12.0", c["green"]),
        ("~", "[id=3] amount: 19.9 → 21.9", c["amber"]),
    ]
    for j, (sym, body, col) in enumerate(lines):
        yy = 354 + j * 34
        p.append(f'<g class="res j{j}">' + text(sym, 72, yy, col, key="mono", size=22, weight=700)
                 + text(body, 102, yy, c["ink"], key="mono", size=22, weight=500) + "</g>")
    p.insert(1, motion_css(0, len(lines), 0))
    p.append(text("only these remain", 692, 354, c["muted"], key="mono", size=15, anchor="end"))
    cx = 50
    for f in FORMATS:
        tw = measure(f, "mono", 19, 500)
        p.append(
            f'<rect x="{cx}" y="470" width="{tw + 30:.1f}" height="40" rx="20" fill="none" '
            f'stroke="{c["line"]}" stroke-width="1.5"/>'
        )
        p.append(text(f, cx + 15, 497, c["muted"], key="mono", size=19, weight=500))
        cx += tw + 42
    p.append(text("today", cx + 4, 497, c["muted"], key="mono", size=17))
    title = TITLE
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {cw} {ch}" width="{cw}" height="{ch}" '
        f'role="img" aria-labelledby="t"><title id="t">{title}</title>' + "".join(p) + "</svg>\n"
    )


def main() -> None:
    import argparse

    global TAGLINE, SUBLINE, TITLE
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--copy", choices=sorted(COPY), default="now", help="banner wording (default: now)")
    copy = COPY[ap.parse_args().copy]
    TAGLINE, SUBLINE, TITLE = copy["tagline"], copy["subline"], copy["title"]
    for theme, c in (("light", LIGHT), ("dark", DARK)):
        path = OUT / f"banner-{theme}.svg"
        path.write_text(banner(c, theme), encoding="utf-8")
        print(path, path.stat().st_size, "bytes")
        path = OUT / f"banner-compact-{theme}.svg"
        path.write_text(banner_compact(c), encoding="utf-8")
        print(path, path.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
