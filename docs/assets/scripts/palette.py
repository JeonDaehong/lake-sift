# SPDX-License-Identifier: Apache-2.0
"""lake-sift colours for the README art: deep lake ink, reed teal, and one amber for
"this row differs". Light and dark sets share roles so every script can draw both."""

LIGHT = {
    "bg": "#F3F7F6",
    "panel": "#FFFFFF",
    "line": "#D5E1E1",
    "ink": "#0D2B33",
    "muted": "#4F6870",  # 5.5:1 on bg
    "faint": "#C3D3D5",
    "teal": "#0F7177",  # 5.3:1 on bg
    "amber": "#B45309",  # text-safe amber, 4.6:1 on bg
    "amber_fill": "#F59E0B",
    "amber_soft": "#FDECC8",
    "green": "#15803D",
    "red": "#B91C1C",
    "term_bg": "#0F1F24",
}

DARK = {
    "bg": "#0B181C",
    "panel": "#11232A",
    "line": "#21414A",
    "ink": "#E6F0F0",
    "muted": "#9FB4B9",  # 8.3:1 on bg
    "faint": "#2A4A53",
    "teal": "#45C4C2",
    "amber": "#F6AD55",
    "amber_fill": "#F59E0B",
    "amber_soft": "#3B2A12",
    "green": "#4ADE80",
    "red": "#F87171",
    "term_bg": "#081215",
}

# Terminal colours (one scheme for both themes: the terminal is always dark).
TERM = {
    "fg": "#D7E3E4",
    "dim": "#7D9499",
    "prompt": "#45C4C2",
    "green": "#4ADE80",
    "red": "#F87171",
    "yellow": "#FBBF24",
    "cyan": "#67E8F9",
    "bold": "#FFFFFF",
}
