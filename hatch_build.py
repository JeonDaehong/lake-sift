"""Adds the Rust core to the wheel when LAKESIFT_BUILD_RUST is set.

Without it (the default, and what `pip install` of the source does) the wheel is pure Python and
needs no Rust. With it, `cargo` builds `rust/` and the wheel gets the tag of this platform; one
wheel serves Python 3.10 and later. An editable install gets the module in `src/lakesift`.

The module contains compiled code of other projects, so the wheel also carries their licences.
"""

from __future__ import annotations

import json
import os
import platform
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_BUILT = {"win32": "_rust.dll", "cygwin": "_rust.dll", "darwin": "lib_rust.dylib"}
_LICENSES = "THIRD-PARTY-LICENSES.txt"


def _macos() -> tuple[str, str]:
    """The oldest macOS the module runs on, and the machine. Not sysconfig's platform: that is
    the one Python was built for, and says universal2 for a module built for one machine."""
    arch = platform.machine()
    oldest = os.environ.get("MACOSX_DEPLOYMENT_TARGET") or ("11.0" if arch == "arm64" else "10.12")
    return oldest, arch


def _licenses(manifest: Path) -> str:
    """The licence files of every crate in the module for this platform, and of Rust itself."""
    host = next(line.split()[1] for line in subprocess.run(
        ["rustc", "-vV"], check=True, capture_output=True, text=True).stdout.splitlines()
        if line.startswith("host:"))
    meta = json.loads(subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", str(manifest),
         "--filter-platform", os.environ.get("CARGO_BUILD_TARGET") or host],
        check=True, capture_output=True, encoding="utf-8").stdout)
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    root = meta["resolve"]["root"]
    used, todo = set(), [root]
    while todo:  # what is linked in; build and test tools are not
        at = todo.pop()
        if at not in used:
            used.add(at)
            todo += [d["pkg"] for d in nodes[at]["deps"]
                     if any(k["kind"] is None for k in d["dep_kinds"])]
    texts: dict[str, list[str]] = {}
    for p in sorted(meta["packages"], key=lambda p: (p["name"], p["version"])):
        if p["id"] not in used or p["id"] == root:
            continue
        title = f"{p['name']} {p['version']} ({p['license']})"
        if p["repository"]:
            title += f" {p['repository']}"
        found = [f for f in sorted(Path(p["manifest_path"]).parent.iterdir())
                 if f.is_file() and f.name.upper().startswith(("LICENSE", "LICENCE", "COPYING",
                                                               "NOTICE", "COPYRIGHT", "UNLICENSE"))]
        if not found:
            found_text = ["(The package has no licence file; its licence is named above.)"]
        else:
            found_text = [f.read_text(encoding="utf-8", errors="replace").strip() for f in found]
        for text in found_text:
            texts.setdefault(text.replace("\r\n", "\n"), []).append(title)
    out = ["The compiled module lakesift/_rust contains code of the Rust standard library\n"
           "(MIT OR Apache-2.0, https://github.com/rust-lang/rust, copyright The Rust Project\n"
           "Contributors; its notices are in COPYRIGHT-library.html of every Rust release) and of\n"
           "the packages below. A text several packages share is printed once."]
    out += ["\n".join(titles) + "\n\n" + text for text, titles in texts.items()]
    return ("\n\n" + "=" * 80 + "\n\n").join(out) + "\n"


class RustCore(BuildHookInterface):
    def initialize(self, version: str, build_data: dict) -> None:
        if self.target_name != "wheel" or os.environ.get("LAKESIFT_BUILD_RUST", "0") in ("", "0"):
            return
        root = Path(self.root)
        manifest = root / "rust" / "Cargo.toml"
        target = Path(os.environ.get("CARGO_TARGET_DIR") or root / "rust" / "target")
        cmd = ["cargo", "build", "--release", "--locked", "--manifest-path", str(manifest),
               "--target-dir", str(target)]
        triple = os.environ.get("CARGO_BUILD_TARGET")
        env, tag = dict(os.environ), sysconfig.get_platform()
        if sys.platform == "darwin":
            env["MACOSX_DEPLOYMENT_TARGET"], arch = _macos()
            tag = f"macosx-{env['MACOSX_DEPLOYMENT_TARGET']}-{arch}"
        subprocess.run(cmd, check=True, env=env)
        built = target / (triple or "") / "release" / _BUILT.get(sys.platform, "lib_rust.so")
        name = "_rust.pyd" if sys.platform == "win32" else "_rust.abi3.so"
        module = root / "src" / "lakesift" / name
        module.unlink(missing_ok=True)  # a new file: the old one may be loaded somewhere
        shutil.copy2(built, module)
        licenses = target / _LICENSES
        licenses.write_text(_licenses(manifest), encoding="utf-8", newline="\n")
        build_data["pure_python"] = False
        build_data["tag"] = f"cp310-abi3-{tag.replace('-', '_').replace('.', '_')}"
        build_data["force_include"][str(module)] = f"lakesift/{name}"
        build_data["force_include"][str(licenses)] = f"lakesift/{_LICENSES}"
