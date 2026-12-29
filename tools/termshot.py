#!/usr/bin/env python3
"""Render a real keelhaul session as an SVG for the README.

The session is executed, not typed out by hand: every line below a prompt is
whatever the binary actually printed when this ran.  A hand-written
transcript drifts out of date silently, and a README whose examples no longer
match the program is worse than one with no examples at all.
"""

from __future__ import annotations

import io
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parent.parent

# Apple's dark system palette, the same one used across this challenge.
BACKDROP = "#1C1C1E"
SURFACE = "#2C2C2E"
BORDER = "#38383A"
TEXT = "#F5F5F7"
MUTED = "#98989D"
PROMPT = "#0A84FF"
ACCENT = "#30D158"
WARN = "#FF9F0A"

FONT = ("ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, monospace")
CHAR_W = 8.8
LINE_H = 19
PADDING = 22
TITLEBAR = 38


def run_session(commands: list[list[str]]) -> list[tuple[str, str]]:
    """Run each command and pair it with what it printed."""
    binary = ROOT / "keelhaul"
    build = subprocess.run(
        ["go", "build", "-o", str(binary), "./cmd/keelhaul"],
        cwd=ROOT, capture_output=True, text=True,
    )
    if build.returncode != 0:
        raise SystemExit(f"build failed:\n{build.stderr}")
    try:
        out: list[tuple[str, str]] = []
        for argv in commands:
            result = subprocess.run(
                [str(binary), *argv], cwd=ROOT, capture_output=True, text=True,
            )
            body = (result.stdout or result.stderr).rstrip("\n")
            out.append(("keelhaul " + " ".join(argv), body))
        return out
    finally:
        binary.unlink(missing_ok=True)


def render(session: list[tuple[str, str]], title: str) -> str:
    rows: list[tuple[str, str]] = []
    for command, output in session:
        rows.append(("prompt", command))
        for line in output.split("\n"):
            rows.append(("output", line))
        rows.append(("blank", ""))
    if rows and rows[-1][0] == "blank":
        rows.pop()

    widest = max((len(text) for _kind, text in rows), default=40)
    width = int(max(560, widest * CHAR_W + PADDING * 2 + 14))
    height = int(TITLEBAR + PADDING * 2 + len(rows) * LINE_H)

    svg = io.StringIO()
    svg.write(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" font-family="{escape(FONT)}" font-size="13">'
    )
    svg.write(f'<rect width="{width}" height="{height}" rx="12" fill="{BACKDROP}"/>')
    svg.write(
        f'<path d="M0 12a12 12 0 0 1 12-12h{width - 24}a12 12 0 0 1 12 12v{TITLEBAR - 12}H0z" '
        f'fill="{SURFACE}"/>'
    )
    svg.write(f'<line x1="0" y1="{TITLEBAR}" x2="{width}" y2="{TITLEBAR}" stroke="{BORDER}"/>')
    for index, colour in enumerate(("#FF5F57", "#FEBC2E", "#28C840")):
        svg.write(f'<circle cx="{20 + index * 18}" cy="{TITLEBAR / 2}" r="5.5" fill="{colour}"/>')
    svg.write(
        f'<text x="{width / 2}" y="{TITLEBAR / 2 + 4}" fill="{MUTED}" font-size="12" '
        f'text-anchor="middle">{escape(title)}</text>'
    )

    y = TITLEBAR + PADDING + 12
    for kind, text in rows:
        if kind == "blank":
            y += LINE_H
            continue
        if kind == "prompt":
            svg.write(
                f'<text x="{PADDING}" y="{y}" fill="{PROMPT}">$</text>'
                f'<text x="{PADDING + CHAR_W * 2}" y="{y}" fill="{TEXT}">'
                f'{escape(text)}</text>'
            )
        else:
            colour = MUTED
            stripped = text.strip()
            if stripped.startswith("caught") or "safety property held" in stripped:
                colour = ACCENT
            elif stripped.startswith(("VIOLATION", "MISSED")) or "violated" in stripped:
                colour = WARN
            elif stripped.startswith("t="):
                colour = TEXT
            elif stripped.startswith(("seed ", "no safety", "still fails")):
                colour = TEXT
            svg.write(f'<text x="{PADDING}" y="{y}" fill="{colour}" '
                      f'xml:space="preserve">{escape(text)}</text>')
        y += LINE_H
    svg.write("</svg>")
    return svg.getvalue()


SESSIONS = {
    "shrink": ("keelhaul - reducing a failure to its essentials", [
        ["shrink", "-nodes", "3", "-seed", "1", "-bug", "blind-commit"],
    ]),
    "search": ("keelhaul - hunting for a safety violation", [
        ["search", "-nodes", "5", "-seeds", "2000"],
        ["search", "-nodes", "5", "-seeds", "2000", "-bug", "accept-stale-term"],
    ]),
}


def main() -> int:
    target = ROOT / "docs"
    target.mkdir(exist_ok=True)
    for name, (title, commands) in SESSIONS.items():
        session = run_session(commands)
        for command, output in session:
            if "panic" in output or "Traceback" in output:
                print(f"FAIL {name}: {command!r} failed:\n{output}", file=sys.stderr)
                return 1
        path = target / f"{name}.svg"
        path.write_text(render(session, title))
        print(f"wrote {path.relative_to(ROOT)}  ({path.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
