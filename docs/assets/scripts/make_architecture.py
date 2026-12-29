# SPDX-License-Identifier: Apache-2.0
"""Draw the architecture picture of lake-sift, light + dark: which part is made of what.

    python docs/assets/scripts/make_architecture.py   # -> docs/assets/architecture-{light,dark}.svg

To change what the picture says, edit the constants below and run it again. A text that no
longer fits its box stops the script instead of running over the edge.

Where each part lives in src/lakesift: cli.py, web/ and action.yml (ways in); core.py and
rules.py (planner); core._check_inputs (input checks); explain.py; render/ and result.py
(reports); sources/ (adapters); engine/ (fingerprints, also inside a database); rust/ (Rust core). Icons are
generic shapes drawn here and languages are named in badges; nobody's logo is used.
"""

from __future__ import annotations

from pathlib import Path

from _svgtext import measure, text
from palette import DARK, LIGHT

OUT = Path(__file__).resolve().parents[1]
W, H = 1200, 722

# Badge and header colour of each language or engine: (light, dark)
HUES = {
    "python": (LIGHT["teal"], DARK["teal"]),
    "duckdb": ("#1D5FA8", "#7CB7F5"),
    "rust": ("#B23A12", "#FF9466"),
    "pushdown": ("#6B4BB0", "#BDA6F7"),
}

# --- What the picture says ---------------------------------------------------------------

WAYS_IN = [("terminal", "CLI"), ("braces", "Python API"), ("browser", "Web UI"), ("check", "GitHub Action")]

PYTHON_PARTS = [
    ("columns", "Planner", "pairs columns"),
    ("pin", "Input checks", "pin snapshots"),
    ("bulb", "Explain", "causes that fit"),
    ("markdown", "Reports", "rows and cells"),
]
ADAPTERS = ("plug", "Source adapters", ["PyArrow", "PyIceberg", "delta-rs", "psycopg"])

# (hue, name, badge, what it does, what goes between it and Python, runs outside lake-sift)
ENGINES = [
    ("duckdb", "DuckDB", "C++", ["exact comparison", "join by key", "spill to disk"], "SQL, Arrow batches", False),
    ("rust", "Rust core", "Rust", ["row fingerprints of", "files compared with", "a database"], "Arrow batches", False),
    ("pushdown", "SQL pushdown", "SQL", ["row fingerprints", "computed inside", "the database"], "SQL", True),
]

RESULTS = [("terminal", "Terminal"), ("braces", "JSON"), ("markdown", "Markdown"), ("browser", "Web page")]
EXIT_CODES = [("0", "same", "green"), ("1", "different", "amber"), ("2", "error", "red")]

UNVERIFIED = "not yet verified"
# (icon, name, caption); the caption UNVERIFIED draws a dashed amber box
SOURCE_GROUPS = [
    ("Files and lakehouse tables", [("file", "Parquet", "file, folder, s3://"),
                                    ("snapshots", "Iceberg", "snapshot, branch"),
                                    ("versions", "Delta", "table version")]),
    ("Databases and warehouses", [("database", "PostgreSQL", "table"),
                                  ("warehouse", "Redshift", UNVERIFIED),
                                  ("warehouse", "Databricks", UNVERIFIED)]),
]
FLOW_FILES = "rows, read through the adapters"
FLOW_DB = "fingerprints, rows of differing buckets"

ALT = (
    "Architecture of lake-sift in layers. Ways in: CLI, Python API, web UI, GitHub Action. The Python layer "
    "holds the planner, input checks, explanations, reports, and the source adapters built on PyArrow, PyIceberg, "
    "delta-rs and psycopg. It talks in SQL and Arrow batches to three engines: DuckDB (C++) for the exact comparison, "
    "join by key and spill to disk; the Rust core for row fingerprints of files compared with a database; and SQL pushdown "
    "for row fingerprints computed inside the database. Results: terminal, JSON, Markdown, web page, and exit code 0 "
    "same, 1 different, 2 error. Data sources: Parquet, Iceberg, Delta, PostgreSQL, and Redshift and Databricks, which "
    "are not yet verified."
)

# --- Drawing -----------------------------------------------------------------------------

ICONS = {  # stroked shapes on a 32 x 32 grid
    "terminal": "M2 5H30V27H2Z M8 12L12 16L8 20 M15 21H22",
    "braces": "M12 5C7 5 9 10 9 13C9 15 7 16 5 16C7 16 9 17 9 19C9 22 7 27 12 27 "
              "M20 5C25 5 23 10 23 13C23 15 25 16 27 16C25 16 23 17 23 19C23 22 25 27 20 27",
    "browser": "M2 5H30V27H2Z M2 11H30 M6 8H7 M10 8H11 M7 16H14V22H7Z M18 17H25 M18 21H25",
    "check": "M16 3A13 13 0 1 1 15.9 3Z M10 16.5L14.5 21L22.5 12",
    "markdown": "M6 3H20L26 9V29H6Z M20 3V9H26 M10 15H22 M10 19H22 M10 23H17",
    "file": "M6 3H20L26 9V29H6Z M20 3V9H26 M11 14V24 M16 14V24 M21 14V24",
    "snapshots": "M3 11H21V29H3Z M7 11V7H25V25H21 M11 7V3H29V21H25 M3 17H21 M12 11V29",
    "versions": "M13 7H29 M13 16H29 M13 25H29 M6 4A3 3 0 1 1 5.9 4Z M6 13A3 3 0 1 1 5.9 13Z M6 22A3 3 0 1 1 5.9 22Z",
    "database": "M4 8A12 4.5 0 0 1 28 8A12 4.5 0 0 1 4 8Z M4 8V24A12 4.5 0 0 0 28 24V8 M4 16A12 4.5 0 0 0 28 16",
    "columns": "M3 5H12V27H3Z M20 5H29V27H20Z M12 12H20 M12 20H20",
    "pin": "M16 30C8 21 6 17 6 13A10 10 0 0 1 26 13C26 17 24 21 16 30Z M16 9A4 4 0 1 1 15.9 9Z",
    "bulb": "M12 23C12 19 7 17 7 11.5A9 9 0 0 1 25 11.5C25 17 20 19 20 23Z M12 27H20 M14 31H18",
    "plug": "M11 2V9 M21 2V9 M7 9H25V15A9 9 0 0 1 7 15Z M16 24V31",
    "warehouse": "M3 13L16 4L29 13V28H3Z M9 28V18H23V28 M9 23H23",
}


def icon(name, x, y, size, col):
    k = size / 32
    return (f'<path transform="translate({x:g} {y:g}) scale({k:g})" d="{ICONS[name]}" fill="none" stroke="{col}" '
            f'stroke-width="{2 / k:.2f}" stroke-linecap="round" stroke-linejoin="round"/>')


def put(t, x, y, col, room, *, anchor="start", key="display", size=17, weight=500):
    """Text that must fit in `room` px."""
    w = measure(t, key, size, weight)
    if w > room:
        raise SystemExit(f"{t!r} is {w:.0f} px wide but has {room:.0f} px: shorten it or widen its box")
    return text(t, x, y, col, key=key, size=size, weight=weight, anchor=anchor)


def box(x, y, w, h, fill, stroke, sw=1.4, rx=10, dash=False):
    d = ' stroke-dasharray="6 5"' if dash else ""
    return (f'<rect x="{x:g}" y="{y:g}" width="{w:g}" height="{h:g}" rx="{rx}" fill="{fill}" stroke="{stroke}" '
            f'stroke-width="{sw}"{d}/>')


def arrow(points, col, both=False):
    """A straight or right-angled line through `points`, with a head at the end (and the start)."""
    def unit(a, b):
        n = abs(b[0] - a[0]) + abs(b[1] - a[1])
        return (b[0] - a[0]) / n, (b[1] - a[1]) / n

    def head(tip, u):
        bx, by = tip[0] - 11 * u[0], tip[1] - 11 * u[1]
        return (f'<path d="M{tip[0]:g} {tip[1]:g}L{bx - 6 * u[1]:g} {by + 6 * u[0]:g}'
                f'L{bx + 6 * u[1]:g} {by - 6 * u[0]:g}Z" fill="{col}"/>')

    pts = [tuple(p) for p in points]
    end, start = unit(pts[-2], pts[-1]), unit(pts[1], pts[0])
    heads = head(pts[-1], end) + (head(pts[0], start) if both else "")
    line = pts[:]
    line[-1] = (pts[-1][0] - 9 * end[0], pts[-1][1] - 9 * end[1])
    if both:
        line[0] = (pts[0][0] - 9 * start[0], pts[0][1] - 9 * start[1])
    d = "M" + "L".join(f"{a:g} {b:g}" for a, b in line)
    return f'<path d="{d}" fill="none" stroke="{col}" stroke-width="2.4" stroke-linejoin="round"/>' + heads


def badge(t, right, cy, fill, ink):
    """A small language label ending at `right`."""
    w = measure(t, "mono", 15, 700) + 18
    return [f'<rect x="{right - w:.1f}" y="{cy - 12:g}" width="{w:.1f}" height="24" rx="12" fill="{fill}"/>',
            put(t, right - w / 2, cy + 5.5, ink, w, anchor="middle", key="mono", size=15, weight=700)]


def header(x, y, w, h, fill, rx):
    return (f'<path d="M{x:g} {y + h:g}V{y + rx:g}A{rx} {rx} 0 0 1 {x + rx:g} {y:g}H{x + w - rx:g}'
            f'A{rx} {rx} 0 0 1 {x + w:g} {y + rx:g}V{y + h:g}Z" fill="{fill}"/>')


def architecture(c: dict, dark: bool) -> str:
    hue = {k: v[dark] for k, v in HUES.items()}
    p = [f'<rect width="{W}" height="{H}" rx="16" fill="{c["bg"]}"/>']
    top, bottom = 18, 492  # of the three upper panels
    lx, lw = 18, 158  # ways in
    cx, cw = 206, 760  # lake-sift
    rx, rw = 996, 186  # results

    # ways in
    p += [box(lx, top, lw, bottom - top, c["panel"], c["line"], rx=14),
          put("Use it from", lx + lw / 2, top + 33, c["ink"], lw - 20, anchor="middle", size=20, weight=700)]
    for i, (ic, name) in enumerate(WAYS_IN):
        y = top + 52 + i * 103
        p += [box(lx + 12, y, lw - 24, 93, c["bg"], c["line"]),
              icon(ic, lx + lw / 2 - 17, y + 15, 34, c["muted"]),
              put(name, lx + lw / 2, y + 76, c["ink"], lw - 32, anchor="middle", size=18, weight=600)]

    # Python layer
    py, py_h = top, 208
    p += [box(cx, py, cw, py_h, c["panel"], hue["python"], sw=2.4, rx=14),
          header(cx, py, cw, 42, hue["python"], 14),
          put("Python layer", cx + 18, py + 29, c["panel"], 300, size=21, weight=700)]
    p += badge("Python", cx + cw - 14, py + 21, c["panel"], hue["python"])
    pw = (cw - 28 - 3 * 10) / 4
    for i, (ic, name, cap) in enumerate(PYTHON_PARTS):
        x, y = cx + 14 + i * (pw + 10), py + 54
        p += [box(x, y, pw, 74, c["bg"], c["line"]), icon(ic, x + 13, y + 23, 28, hue["python"]),
              put(name, x + 53, y + 33, c["ink"], pw - 59, size=18, weight=700),
              put(cap, x + 53, y + 56, c["muted"], pw - 57, size=16)]
    ic, name, libs = ADAPTERS
    x, y = cx + 14, py + 138
    p += [box(x, y, cw - 28, 56, c["bg"], c["line"]), icon(ic, x + 13, y + 14, 28, hue["python"]),
          put(name, x + 53, y + 35, c["ink"], 170, size=18, weight=700)]
    x += 218
    lib_w = (cx + cw - 14 - 12 - x - 3 * 10) / 4
    for i, lib in enumerate(libs):
        lib_x = x + i * (lib_w + 10)
        p += [box(lib_x, y + 11, lib_w, 34, c["panel"], hue["python"], rx=17),
              put(lib, lib_x + lib_w / 2, y + 34, c["ink"], lib_w - 16, anchor="middle", size=16.5, weight=600)]

    # engines
    ey = py + py_h + 50
    p += [box(cx, ey, cw, bottom - ey, c["panel"], c["muted"], sw=1.8, rx=14),
          put("Engines", cx + 18, ey + 31, c["ink"], 200, size=21, weight=700)]
    ew = (cw - 28 - 2 * 14) / 3
    for i, (kind, name, lang, does, link, outside) in enumerate(ENGINES):
        x, y, h = cx + 14 + i * (ew + 14), ey + 46, bottom - 14 - ey - 46
        p += [box(x, y, ew, h, c["bg"], hue[kind], sw=2.2, dash=outside),
              header(x, y, ew, 44, hue[kind], 10).replace("/>", f' stroke="{hue[kind]}" stroke-width="2.2"/>'),
              put(name, x + 14, y + 30, c["panel"], ew - 80, size=20, weight=700)]
        p += badge(lang, x + ew - 11, y + 22, c["panel"], hue[kind])
        p += [put(t, x + 16, y + 74 + 26 * k, c["ink"], ew - 28, size=18) for k, t in enumerate(does)]
        ax = x + 24
        p += [arrow([(ax, py + py_h + 1), (ax, ey - 1)], hue[kind], both=True),
              put(link, ax + 16, ey - 19, c["muted"], ew - 44)]

    # results
    p += [box(rx, top, rw, bottom - top, c["panel"], c["line"], rx=14),
          put("Get the answer", rx + rw / 2, top + 33, c["ink"], rw - 20, anchor="middle", size=20, weight=700)]
    for i, (ic, name) in enumerate(RESULTS):
        y = top + 52 + i * 60
        p += [box(rx + 12, y, rw - 24, 50, c["bg"], c["line"]),
              icon(ic, rx + 26, y + 11, 28, c["muted"]),
              put(name, rx + 66, y + 31, c["ink"], rw - 84, size=18, weight=600)]
    y = top + 52 + 4 * 60
    p += [box(rx + 12, y, rw - 24, bottom - 12 - y, c["bg"], c["line"]),
          put("Exit code", rx + 26, y + 29, c["ink"], rw - 50, size=18, weight=600)]
    for i, (code, meaning, role) in enumerate(EXIT_CODES):
        yy = y + 57 + i * 37
        p += [f'<circle cx="{rx + 38}" cy="{yy}" r="13" fill="none" stroke="{c[role]}" stroke-width="2"/>',
              put(code, rx + 38, yy + 6, c[role], 20, anchor="middle", key="mono", size=16, weight=700),
              put(meaning, rx + 60, yy + 6, c["ink"], rw - 78)]

    side = py + py_h / 2  # both side arrows meet the Python layer: it takes the call and reports
    p += [arrow([(lx + lw, side), (cx - 1, side)], c["muted"]), arrow([(cx + cw + 1, side), (rx, side)], c["muted"])]

    # data sources
    sy = 546
    p += [box(18, sy, W - 36, H - 18 - sy, c["panel"], c["line"], rx=14)]
    half = (W - 36) / 2
    for g, (title, items) in enumerate(SOURCE_GROUPS):
        gx = 18 + g * half
        centre = gx + half / 2
        p.append(put(title, centre, sy + 32, c["ink"], half - 40, anchor="middle", size=20, weight=700))
        tw = (half - 32 - 2 * 12) / 3
        for i, (ic, name, cap) in enumerate(items):
            x, y = gx + 16 + i * (tw + 12), sy + 48
            odd = cap == UNVERIFIED
            p += [box(x, y, tw, 94, c["bg"], c["amber"] if odd else c["line"], dash=odd),
                  icon(ic, x + 14, y + 14, 30, c["muted"]),
                  put(name, x + 54, y + 36, c["ink"], tw - 62, size=19, weight=700),
                  put(cap, x + tw / 2, y + 74, c["amber"] if odd else c["muted"], tw - 16, anchor="middle",
                      size=16.5, weight=600 if odd else 500)]
    p.append(f'<path d="M{18 + half:g} {sy + 18}V{H - 36}" stroke="{c["line"]}" stroke-width="1.4"/>')
    for x, label, both in ((309, FLOW_FILES, False), (744, FLOW_DB, True)):
        p += [arrow([(x, sy), (x, bottom + 1)], c["muted"], both=both),
              put(label, x + 16, (sy + bottom) / 2 + 6, c["muted"], W - 34 - x)]

    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
            f'aria-labelledby="at"><title id="at">{ALT}</title>' + "".join(p) + "</svg>\n")


def main() -> None:
    for theme, c in (("light", LIGHT), ("dark", DARK)):
        path = OUT / f"architecture-{theme}.svg"
        path.write_text(architecture(c, theme == "dark"), encoding="utf-8", newline="\n")
        print(path.name)


if __name__ == "__main__":
    main()
