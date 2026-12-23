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

"""`lake-sift web` — parse the web-server flags and run uvicorn.

Invoked from the console entry point (see `lakesift.cli.main_entry`), not through Typer,
so that the existing `lake-sift <left> <right>` diff invocation keeps working untouched.
"""

from __future__ import annotations

import argparse
import sys
from typing import Optional, Sequence

from lakesift import __version__
from lakesift.web import DEFAULT_PORT, default_db_path

_MISSING = (
    "The web UI needs extra packages. Install them with:\n\n"
    "    pip install 'lake-sift[web]'\n"
)


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="lake-sift web",
        description="Launch the lake-sift web UI (run-history dashboard).",
    )
    p.add_argument("--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1)")
    p.add_argument(
        "--port", type=int, default=DEFAULT_PORT,
        help=f"Port (default: {DEFAULT_PORT} - 'SIFT' on a phone keypad)",
    )
    p.add_argument(
        "--db", default=None,
        help="SQLite run-history file (default: ~/.lake-sift/history.db)",
    )
    p.add_argument(
        "--show-values", action="store_true",
        help="Store and show cell values. By default runs keep keys, column names and "
        "counts only, and values already in the history are shown masked.",
    )
    return p


def run(argv: Optional[Sequence[str]] = None) -> None:
    args = _build_parser().parse_args(argv)

    try:
        import uvicorn  # noqa: F401
        from lakesift.web.app import create_app
        from lakesift.web.store import RunStore
    except ModuleNotFoundError:
        sys.stderr.write(_MISSING)
        raise SystemExit(2)

    db_path = args.db or str(default_db_path())
    store = RunStore(db_path)
    from lakesift.web.app import LOOPBACK_HOSTS

    loopback = args.host in LOOPBACK_HOSTS
    # Bound to loopback: only accept loopback Host headers (defeats DNS rebinding).
    app = create_app(
        store,
        allowed_hosts=set(LOOPBACK_HOSTS) if loopback else None,
        show_values=args.show_values,
    )
    if not loopback:
        sys.stderr.write(
            "  WARNING: bound to a non-loopback address. The web UI has no authentication;\n"
            "           anyone who can reach this port can run diffs with this process's\n"
            "           credentials. Put it behind an authenticating proxy.\n"
        )

    sys.stderr.write(
        f"lake-sift {__version__} - web UI\n"
        f"  history:  {db_path}\n"
        f"  serving:  http://{args.host}:{args.port}\n"
    )
    import uvicorn

    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":  # pragma: no cover
    run()
