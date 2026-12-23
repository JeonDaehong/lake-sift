# SPDX-License-Identifier: Apache-2.0
"""Run real lake-sift commands on a generated migration and draw what they printed.

Nothing in the picture is typed by hand: the script builds the data, runs the installed
`lake-sift`, captures its coloured output (rich, forced to ANSI), and turns each line into
SVG outlines. A plain transcript with the timings lands next to the SVG so a reviewer can
diff it against a fresh run.

    pip install -e ".[delta]" fonttools uharfbuzz numpy pywinpty  # pywinpty: Windows only
    python docs/assets/scripts/record_terminal.py
    # -> docs/assets/terminal-demo.svg, docs/assets/terminal-demo.txt

The SVG plays the run back and loops (CSS only, so it moves inside a README <img>): each
command is typed, then each output line appears at the second it really arrived from the
terminal. The rest state, and what readers with "reduce motion" see, is the final frame.
`--still` writes only that final frame.

The scenario: an `orders` table (1,000,000 rows) exported from the old system as Parquet
and loaded into a Delta table by the migration. The load dropped two rows, wrote one row
twice under a new key, rounded a handful of amounts differently, lost one refund, and
stamped `updated_at` with the load time (so the demo excludes that column with `-x`).
"""

from __future__ import annotations

import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from _svgtext import measure, text
from palette import TERM

OUT = Path(__file__).resolve().parents[1]
N = 1_000_000
FONT = 15
LINE_H = 23
PAD_X, PAD_TOP = 26, 64
COLS = 100
BG = "#0F1F24"


def build_data(root: Path) -> None:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    from deltalake import write_deltalake

    rng = np.random.default_rng(7)
    order_id = np.arange(100_001, 100_001 + N, dtype=np.int64)
    customer = rng.integers(1, 50_000, N, dtype=np.int64)
    status = np.array(["paid", "shipped", "delivered", "refunded"])[rng.integers(0, 4, N)]
    cents = rng.integers(100, 50_000, N)
    amount = cents / 100.0
    updated = np.datetime64("2026-01-01T00:00:00") + rng.integers(0, 300 * 86400, N).astype("timedelta64[s]")
    loaded = np.full(N, np.datetime64("2026-12-20T03:00:00"), dtype="datetime64[s]")

    legacy = pa.table(
        {
            "order_id": order_id,
            "customer_id": customer,
            "status": status,
            "amount": amount,
            "updated_at": updated.astype("datetime64[us]"),
        }
    )
    pq.write_table(legacy, root / "orders_legacy.parquet")

    # What the migration produced
    m_status = status.copy()
    m_amount = amount.copy()
    for i in (41_217, 388_004, 702_950):  # amounts rounded half-down instead of half-up
        m_amount[i] = round(m_amount[i] - 0.01, 2)
    m_status[523_118] = "paid"  # a refund lost in the cut-over
    if status[523_118] == "paid":
        m_status[523_118] = "shipped"
    keep = np.ones(N, dtype=bool)
    keep[[91_406, 640_377]] = False  # two rows never arrived
    migrated = pa.table(
        {
            "order_id": order_id[keep],
            "customer_id": customer[keep],
            "status": m_status[keep],
            "amount": m_amount[keep],
            # the loader stamps every row with its load time, so this column always differs
            "updated_at": loaded.astype("datetime64[us]")[keep],
        }
    )
    extra = migrated.slice(10, 1).to_pydict()
    extra["order_id"] = [1_100_001]
    migrated = pa.concat_tables([migrated, pa.table(extra, schema=migrated.schema)])
    write_deltalake(str(root / "orders_migrated"), migrated)


_SGR = re.compile(r"\x1b\[([0-9;]*)m")
# terminal chatter that is not text: other CSI sequences (cursor, modes) and OSC titles
_NOISE = re.compile(r"\x1b\[[0-9;?]*[A-Za-ln-z]|\x1b\][^\x07]*\x07|\x1b[=>]")
_COLOR = {"31": "red", "32": "green", "33": "yellow", "36": "cyan", "91": "red", "92": "green", "93": "yellow", "96": "cyan"}


def parse_ansi(line: str) -> list[tuple[str, str | None, bool, bool]]:
    """Split one ANSI line into (text, colour, bold, dim) runs."""
    runs = []
    pos, bold, dim, color = 0, False, False, None
    for m in _SGR.finditer(line):
        if m.start() > pos:
            runs.append((line[pos : m.start()], color, bold, dim))
        for code in (m.group(1) or "0").split(";"):
            if code in ("0", ""):
                bold = dim = False
                color = None
            elif code == "1":
                bold = True
            elif code == "2":
                dim = True
            elif code == "22":
                bold = dim = False
            elif code in _COLOR:
                color = _COLOR[code]
            elif code == "39":
                color = None
        pos = m.end()
    if pos < len(line):
        runs.append((line[pos:], color, bold, dim))
    return runs


def _env() -> dict:
    env = dict(os.environ, COLUMNS=str(COLS), LINES="60", TERM="xterm-256color", PYTHONIOENCODING="utf-8")
    env.pop("NO_COLOR", None)
    env.pop("FORCE_COLOR", None)
    return env


def _clean(raw: str) -> str:
    return _NOISE.sub("", raw).replace("\r\n", "\n").replace("\r", "")


def run(cmd: list[str], cwd: Path) -> tuple[str, int, float, list[float]]:
    """Run `cmd` attached to a pseudo-terminal, exactly as a person at a shell would,
    and return (output with ANSI colours, exit code, wall seconds, arrival second of each
    output line). The arrival times drive the animation, so lines appear when they really did."""
    stamps: list[tuple[float, int]] = []  # (seconds since start, raw length so far)
    exe = shutil.which(cmd[0]) or cmd[0]
    t0 = time.perf_counter()
    if os.name == "nt":
        import winpty  # pip install pywinpty (ConPTY)

        proc = winpty.PtyProcess.spawn(
            subprocess.list2cmdline([exe, *cmd[1:]]), dimensions=(60, COLS), cwd=str(cwd), env=_env()
        )
        out = ""
        while True:
            try:
                out += proc.read(65536)
                stamps.append((time.perf_counter() - t0, len(out)))
            except EOFError:
                break
        proc.wait()
        code = proc.exitstatus
    else:
        import pty

        master, slave = pty.openpty()
        os.set_blocking(master, True)
        p = subprocess.Popen([exe, *cmd[1:]], cwd=cwd, env=_env(), stdin=slave, stdout=slave, stderr=slave)
        os.close(slave)
        chunks = []
        while True:
            try:
                data = os.read(master, 65536)
            except OSError:
                break
            if not data:
                break
            chunks.append(data)
            stamps.append((time.perf_counter() - t0, sum(len(c) for c in chunks)))
        code = p.wait()
        raw = b"".join(chunks)
        out = raw.decode("utf-8", "replace")
        # byte offsets -> character offsets
        stamps = [(t, len(raw[:n].decode("utf-8", "replace"))) for t, n in stamps]
    took = time.perf_counter() - t0
    clean = _clean(out)
    n_lines = len(clean.rstrip("\n").split("\n"))
    arrive = [took] * n_lines
    seen = 0
    for t, n in stamps:
        done = _clean(out[:n]).count("\n")
        for i in range(seen, min(done, n_lines)):
            arrive[i] = t
        seen = max(seen, done)
    return clean, code, took, arrive


TYPE_S = 0.028  # seconds per typed character (the only part not played back at real speed)
HOLD_S = 4.5  # final frame stays this long before the loop restarts


def svg(sessions: list[tuple[str, str, int, float, list[float]]], footer: str, animate: bool = True) -> str:
    """Draw the sessions as a terminal window.

    With `animate`, the SVG plays the sessions back and loops: each command is typed, then
    every output line appears at the second it really arrived from the pseudo-terminal
    (`run()` records it). Without CSS animation (or with prefers-reduced-motion) the picture
    rests on the final frame, which is the full transcript.
    """
    # lines: (runs, kind, session index, appear second)
    lines: list[tuple[list, str, int, float]] = []
    t = 0.6
    typing: list[tuple[int, int, float, float, float]] = []  # (line, chars, start, end, output second)
    for s_i, (shown, out, code, took, arrive) in enumerate(sessions):
        start = t
        end = start + TYPE_S * len(shown)
        enter = end + 0.35
        typing.append((len(lines), len(shown), start, end, enter + min(arrive)))
        lines.append(([("$ ", "prompt", True, False), (shown, None, True, False)], "cmd", s_i, start))
        for k, raw in enumerate(out.rstrip("\n").split("\n")):
            lines.append((parse_ansi(raw), "out", s_i, enter + arrive[k] + 0.03 * k))
        lines.append(([(f"# exit {code} · {took:.2f}s wall", None, False, True)], "exit", s_i, enter + took + 0.05))
        t = enter + took + 1.3
        lines.append(([], "blank", s_i, t))
    lines.pop()
    loop = lines[-1][3] + HOLD_S

    cw = measure("M", "mono", FONT, 400)
    longest = max(sum(len(r[0]) for r in runs) for runs, *_ in lines)
    width = int(PAD_X * 2 + cw * max(longest + 2, 72))
    height = PAD_TOP + LINE_H * len(lines) + 30
    p: list[str] = [
        f'<rect width="{width}" height="{height}" rx="14" fill="{BG}"/>',
        f'<rect width="{width}" height="40" rx="14" fill="#16292F"/>',
        f'<rect y="26" width="{width}" height="14" fill="#16292F"/>',
    ]
    for i, col in enumerate(("#F87171", "#FBBF24", "#4ADE80")):
        p.append(f'<circle cx="{24 + i * 20}" cy="20" r="6" fill="{col}" opacity="0.85"/>')
    p.append(text("lake-sift · migration check", width / 2, 25, TERM["dim"], key="mono", size=13, anchor="middle"))

    css: list[str] = []
    pct = lambda sec: f"{100 * sec / loop:.3f}"  # noqa: E731
    for i, (runs, kind, _s, at) in enumerate(lines):
        y = PAD_TOP + i * LINE_H
        x = PAD_X
        g: list[str] = []
        for chunk, color, bold, dim in runs:
            fill = TERM[color] if color else TERM["dim"] if dim else TERM["bold"] if bold else TERM["fg"]
            weight = 700 if bold else 400
            g.append(text(chunk, x, y, fill, key="mono", size=FONT, weight=weight))
            x += cw * len(chunk)
        if not g:
            continue
        p.append(f'<g class="ln l{i}">' + "".join(g) + "</g>")
        css.append(f"@keyframes l{i}{{0%,{pct(at)}%{{opacity:0}}{pct(at + 0.02)}%,97%{{opacity:1}}100%{{opacity:0}}}}"
                   f".l{i}{{animation-name:l{i}}}")
    for n, (li, chars, start, end, out_at) in enumerate(typing):
        y = PAD_TOP + li * LINE_H
        x0 = PAD_X + cw * 2
        dx = cw * chars
        # a background-coloured cover slides right one character at a time, uncovering the
        # command as if typed; the cursor rides on its left edge until the output arrives
        p.append(f'<g class="ty t{n}"><rect x="{x0:.1f}" y="{y - FONT}" width="{dx + cw * 2:.1f}" '
                 f'height="{LINE_H}" fill="{BG}"/></g>')
        p.append(f'<g class="ty c{n}"><rect x="{x0:.1f}" y="{y - FONT + 1}" width="{cw:.1f}" height="{FONT + 3}" '
                 f'fill="{TERM["fg"]}" opacity="0.8"/></g>')
        a, b, o = pct(start), pct(end), pct(out_at)
        css.append(f"@keyframes t{n}{{0%,{a}%{{opacity:1;transform:translateX(0)}}{b}%{{opacity:1;"
                   f"transform:translateX({dx:.1f}px)}}{pct(end + 0.01)}%,100%{{opacity:0;transform:translateX({dx:.1f}px)}}}}"
                   f".t{n}{{animation-name:t{n};animation-timing-function:steps({chars},end)}}")
        css.append(f"@keyframes c{n}{{0%,{a}%{{opacity:0;transform:translateX(0)}}{pct(start + 0.01)}%{{opacity:1;"
                   f"transform:translateX(0)}}{b}%{{opacity:1;"
                   f"transform:translateX({dx:.1f}px)}}{o}%{{opacity:1;transform:translateX({dx:.1f}px)}}"
                   f"{pct(out_at + 0.01)}%,100%{{opacity:0;transform:translateX({dx:.1f}px)}}}}"
                   f".c{n}{{animation-name:c{n};animation-timing-function:steps({chars},end)}}")
    p.append(text(footer, PAD_X, height - 12, TERM["dim"], key="mono", size=11))

    style = ""
    if animate:
        style = (
            "<style>.ty{opacity:0}"
            f".ln,.ty{{animation-duration:{loop:.2f}s;animation-iteration-count:infinite;animation-fill-mode:both;"
            "animation-timing-function:linear}" + "".join(css)
            + "@media (prefers-reduced-motion:reduce){.ln,.ty{animation:none}}</style>"
        )
    else:
        p = [e for e in p if 'class="ty' not in e]
    title = "Terminal: lake-sift compares a Parquet export with the migrated Delta table"
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" '
        f'height="{height}" role="img" aria-labelledby="tt"><title id="tt">{title}</title>'
        + style + "".join(p) + "</svg>\n"
    )


def main() -> None:
    import argparse

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--still", action="store_true", help="draw the final frame only, without the playback loop")
    args = ap.parse_args()
    work = Path(tempfile.mkdtemp(prefix="lake-sift-demo-"))
    try:
        build_data(work)
        version = subprocess.run(
            [shutil.which("lake-sift") or "lake-sift", "--version"], capture_output=True, text=True
        ).stdout.strip()
        cmds = [
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "--summary"],
            # Synthetic data, so the recording turns on --show-values to show the cell
            # values; by default lake-sift prints keys, column names and counts only.
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "-x", "updated_at",
             "--show-values"],
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "-x", "updated_at", "--json"],
        ]
        sessions = []
        for cmd in cmds:
            out, code, took, arrive = run(cmd, work)
            shown = " ".join(cmd)
            sessions.append((shown, out, code, took, arrive))
        env = f"{version} · {platform.system()} {platform.machine()} · Python {platform.python_version()} · {N:,} rows each side"
        (OUT / "terminal-demo.svg").write_text(svg(sessions[:2], env, animate=not args.still), encoding="utf-8")
        with open(OUT / "terminal-demo.txt", "w", encoding="utf-8") as f:
            f.write(f"# generated by docs/assets/scripts/record_terminal.py\n# {env}\n")
            for shown, out, code, took, _ in sessions:
                plain = _SGR.sub("", out)
                f.write(f"\n$ {shown}\n{plain.rstrip()}\n# exit {code} · {took:.2f}s wall\n")
        print((OUT / "terminal-demo.txt").read_text(encoding="utf-8"))
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
