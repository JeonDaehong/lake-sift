"""Adds the Rust core to the wheel when LAKESIFT_BUILD_RUST is set.

Without it (the default, and what `pip install` of the source does) the wheel is pure Python and
needs no Rust. With it, `cargo` builds `rust/` and the wheel gets the tag of this platform; one
wheel serves Python 3.10 and later. An editable install gets the module in `src/lakesift`.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_BUILT = {"win32": "_rust.dll", "cygwin": "_rust.dll", "darwin": "lib_rust.dylib"}


class RustCore(BuildHookInterface):
    def initialize(self, version: str, build_data: dict) -> None:
        if self.target_name != "wheel" or os.environ.get("LAKESIFT_BUILD_RUST", "0") in ("", "0"):
            return
        root = Path(self.root)
        target = Path(os.environ.get("CARGO_TARGET_DIR") or root / "rust" / "target")
        cmd = ["cargo", "build", "--release", "--locked", "--manifest-path",
               str(root / "rust" / "Cargo.toml"), "--target-dir", str(target)]
        triple = os.environ.get("CARGO_BUILD_TARGET")
        subprocess.run(cmd, check=True)
        built = target / (triple or "") / "release" / _BUILT.get(sys.platform, "lib_rust.so")
        name = "_rust.pyd" if sys.platform == "win32" else "_rust.abi3.so"
        module = root / "src" / "lakesift" / name
        module.unlink(missing_ok=True)  # a new file: the old one may be loaded somewhere
        shutil.copy2(built, module)
        platform = sysconfig.get_platform().replace("-", "_").replace(".", "_")
        build_data["pure_python"] = False
        build_data["tag"] = f"cp310-abi3-{platform}"
        build_data["force_include"][str(module)] = f"lakesift/{name}"
