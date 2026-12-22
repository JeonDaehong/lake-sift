# SPDX-License-Identifier: Apache-2.0
"""Run real lake-sift commands on a generated migration and draw what they printed.

Nothing in the picture is typed by hand: the script builds the data, runs the installed
`lake-sift`, captures its coloured output (rich, forced to ANSI), and turns each line into
SVG outlines. A plain transcript with the timings lands next to the SVG so a reviewer can
diff it against a fresh run.

    pip install -e ".[delta]" fonttools uharfbuzz numpy pywinpty  # pywinpty: Windows only
    python docs/assets/scripts/record_terminal.py
    # -> docs/assets/terminal-demo.svg, docs/assets/terminal-demo.txt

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


def run(cmd: list[str], cwd: Path) -> tuple[str, int, float]:
    """Run `cmd` attached to a pseudo-terminal, exactly as a person at a shell would,
    and return (raw output with ANSI colours, exit code, wall seconds)."""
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
        code = p.wait()
        out = b"".join(chunks).decode("utf-8", "replace")
    took = time.perf_counter() - t0
    out = _NOISE.sub("", out).replace("\r\n", "\n").replace("\r", "")
    return out, code, took


def svg(sessions: list[tuple[str, str, int, float]], footer: str) -> str:
    lines: list[list[tuple[str, str]]] = []
    for shown, out, code, took in sessions:
        lines.append([("$ ", "prompt", True, False), (shown, None, True, False)])
        for raw in out.rstrip("\n").split("\n"):
            lines.append(parse_ansi(raw))
        lines.append([(f"# exit {code} · {took:.2f}s wall", None, False, True)])
        lines.append([])
    lines.pop()

    cw = measure("M", "mono", FONT, 400)
    longest = max(sum(len(r[0]) for r in runs) for runs in lines)
    width = int(PAD_X * 2 + cw * max(longest + 2, 72))
    height = PAD_TOP + LINE_H * len(lines) + 30
    p: list[str] = [
        f'<rect width="{width}" height="{height}" rx="14" fill="#0F1F24"/>',
        f'<rect width="{width}" height="40" rx="14" fill="#16292F"/>',
        f'<rect y="26" width="{width}" height="14" fill="#16292F"/>',
    ]
    for i, col in enumerate(("#F87171", "#FBBF24", "#4ADE80")):
        p.append(f'<circle cx="{24 + i * 20}" cy="20" r="6" fill="{col}" opacity="0.85"/>')
    p.append(text("lake-sift · migration check", width / 2, 25, TERM["dim"], key="mono", size=13, anchor="middle"))

    body: list[str] = []
    for i, runs in enumerate(lines):
        y = PAD_TOP + i * LINE_H
        x = PAD_X
        for chunk, color, bold, dim in runs:
            fill = TERM[color] if color else TERM["dim"] if dim else TERM["bold"] if bold else TERM["fg"]
            weight = 700 if bold else 400
            body.append(text(chunk, x, y, fill, key="mono", size=FONT, weight=weight))
            x += cw * len(chunk)
    p.extend(body)
    p.append(text(footer, PAD_X, height - 12, TERM["dim"], key="mono", size=11))

    title = "Terminal: lake-sift compares a Parquet export with the migrated Delta table"
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" '
        f'height="{height}" role="img" aria-labelledby="tt"><title id="tt">{title}</title>'
        + "".join(p) + "</svg>\n"
    )


def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="lake-sift-demo-"))
    try:
        build_data(work)
        version = subprocess.run(
            [shutil.which("lake-sift") or "lake-sift", "--version"], capture_output=True, text=True
        ).stdout.strip()
        cmds = [
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "--summary"],
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "-x", "updated_at"],
            ["lake-sift", "orders_legacy.parquet", "delta:orders_migrated", "-k", "order_id", "-x", "updated_at", "--json"],
        ]
        sessions = []
        for cmd in cmds:
            out, code, took = run(cmd, work)
            shown = " ".join(cmd)
            sessions.append((shown, out, code, took))
        env = f"{version} · {platform.system()} {platform.machine()} · Python {platform.python_version()} · {N:,} rows each side"
        (OUT / "terminal-demo.svg").write_text(svg(sessions[:2], env), encoding="utf-8")
        with open(OUT / "terminal-demo.txt", "w", encoding="utf-8") as f:
            f.write(f"# generated by docs/assets/scripts/record_terminal.py\n# {env}\n")
            for shown, out, code, took in sessions:
                plain = _SGR.sub("", out)
                f.write(f"\n$ {shown}\n{plain.rstrip()}\n# exit {code} · {took:.2f}s wall\n")
        print((OUT / "terminal-demo.txt").read_text(encoding="utf-8"))
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
