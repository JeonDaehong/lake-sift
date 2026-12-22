# SPDX-License-Identifier: Apache-2.0
"""Turn text into SVG outlines so the README art looks the same everywhere.

GitHub and PyPI serve an SVG through an <img> tag, which cannot load web fonts and
falls back to whatever the viewer has installed. Every glyph is therefore drawn as a
path from two OFL fonts, fetched once from a pinned google/fonts commit and checked
against a SHA-256:

* Space Grotesk (display, headings)
* JetBrains Mono (terminal, numbers)

Set LAKESIFT_FONT_DIR to use an existing copy instead of downloading.
"""

from __future__ import annotations

import hashlib
import os
import urllib.request
from functools import lru_cache
from pathlib import Path

import uharfbuzz as hb
from fontTools.pens.basePen import BasePen

_COMMIT = "ba5b6e57f9ba58c967fbe54dafb5eaa12fcc77c9"
_BASE = f"https://raw.githubusercontent.com/google/fonts/{_COMMIT}/ofl"
FONTS = {
    "display": (
        "SpaceGrotesk[wght].ttf",
        f"{_BASE}/spacegrotesk/SpaceGrotesk%5Bwght%5D.ttf",
        "acad6de1fc93436f5c0f1f4137751ef04f1aea3063e7036535970ffcfbd79f72",
    ),
    "mono": (
        "JetBrainsMono[wght].ttf",
        f"{_BASE}/jetbrainsmono/JetBrainsMono%5Bwght%5D.ttf",
        "48715a42ec242c21e9f02692891e147d022299a52e48d5e413e1a942193ffeda",
    ),
}


def _font_dir() -> Path:
    d = os.environ.get("LAKESIFT_FONT_DIR")
    return Path(d) if d else Path.home() / ".cache" / "lake-sift-readme-fonts"


def font_path(key: str) -> Path:
    name, url, sha = FONTS[key]
    path = _font_dir() / name
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(url, timeout=60) as r:  # noqa: S310 - pinned https URL
            data = r.read()
        path.write_bytes(data)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != sha:
        raise SystemExit(f"{path}: sha256 {digest} != expected {sha}")
    return path


@lru_cache(maxsize=None)
def _font(key: str, weight: int) -> tuple[hb.Font, int]:
    face = hb.Face(hb.Blob.from_file_path(str(font_path(key))))
    font = hb.Font(face)
    font.set_variations({"wght": weight})
    return font, face.upem


class _PathPen(BasePen):
    """Collect a glyph outline as SVG path commands, already placed and scaled."""

    def __init__(self, ox: float, oy: float, s: float):
        super().__init__(None)
        self.ox, self.oy, self.s = ox, oy, s
        self.parts: list[str] = []

    def _p(self, pt) -> str:
        x = self.ox + pt[0] * self.s
        y = self.oy - pt[1] * self.s
        return f"{x:.1f} {y:.1f}"

    def _moveTo(self, pt):
        self.parts.append("M" + self._p(pt))

    def _lineTo(self, pt):
        self.parts.append("L" + self._p(pt))

    def _curveToOne(self, p1, p2, p3):
        self.parts.append(f"C{self._p(p1)} {self._p(p2)} {self._p(p3)}")

    def _qCurveToOne(self, p1, p2):
        self.parts.append(f"Q{self._p(p1)} {self._p(p2)}")

    def _closePath(self):
        self.parts.append("Z")


def measure(text: str, key: str, size: float, weight: int = 400, tracking: float = 0.0) -> float:
    """Advance width of `text` in px."""
    return _shape(text, key, size, weight, tracking)[1]


def _shape(text, key, size, weight, tracking):
    if not text:
        return [], 0.0
    font, upem = _font(key, weight)
    buf = hb.Buffer()
    buf.add_str(text)
    buf.guess_segment_properties()
    hb.shape(font, buf, {"kern": True, "liga": False, "calt": False})
    s = size / upem
    glyphs, x = [], 0.0
    for info, pos in zip(buf.glyph_infos, buf.glyph_positions):
        glyphs.append((info.codepoint, x + pos.x_offset * s, pos.y_offset * s))
        x += pos.x_advance * s + tracking
    if glyphs:
        x -= tracking
    return glyphs, x


def text_path(
    text: str,
    x: float,
    y: float,
    *,
    key: str = "display",
    size: float = 16,
    weight: int = 400,
    anchor: str = "start",
    tracking: float = 0.0,
) -> str:
    """SVG path data for `text` with its baseline at (x, y)."""
    font, upem = _font(key, weight)
    glyphs, width = _shape(text, key, size, weight, tracking)
    if anchor == "middle":
        x -= width / 2
    elif anchor == "end":
        x -= width
    s = size / upem
    out: list[str] = []
    for gid, gx, gy in glyphs:
        pen = _PathPen(x + gx, y - gy, s)
        font.draw_glyph_with_pen(gid, pen)
        out.extend(pen.parts)
    return "".join(out)


def text(
    t: str,
    x: float,
    y: float,
    fill: str,
    *,
    cls: str | None = None,
    **kw,
) -> str:
    """A filled <path> for `t`; `cls` lets a stylesheet recolour it (dark mode)."""
    d = text_path(t, x, y, **kw)
    if not d:
        return ""
    attr = f' class="{cls}"' if cls else f' fill="{fill}"'
    return f'<path{attr} d="{d}"/>'
