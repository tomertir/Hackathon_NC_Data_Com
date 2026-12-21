"""
ui.py - Everything a human sees: colors, boxes, the Overseer's eye, typewriter text.

No sockets here. The Terminal and the Depot call these functions to talk to people,
which keeps network code isolated from user-interface code.
"""

import os
import sys
import textwrap
import time


# Configuration #
USE_COLOR = sys.stdout.isatty() and "NO_COLOR" not in os.environ
ANIMATE = sys.stdout.isatty()          # no typewriter effect when output goes to a file
TYPEWRITER_DELAY_SEC = 0.015
PAUSE_STEP_SEC = 0.5
BOX_WIDTH = 66

RESET, BOLD, DIM = "\033[0m", "\033[1m", "\033[2m"
RED, GREEN, YELLOW, BLUE, MAGENTA, CYAN = (f"\033[{code}m" for code in range(31, 37))

OVERSEER_EYE = r"""
                               .  :  .
             ((    \ | /    ))
            (((      \|/      )))
                     |
          .----------+----------.
         /  .-------------------.  \
        |   |   ___       ___   |   |
        |   |  (@_@)     (@_@)  |   |
        |   |         ^         |   |
        |   |   [=|=|=|=|=|=]   |   |
         \  '-------------------'  /
          '-.__________________.-'
           _|_|_    .------.   _|_|_
          [_____]   | 0xAB |  [_____]
                    '------'
"""


def paint(text: str, *styles: str) -> str:
    """Wrap text in ANSI styles (only when writing to a real terminal)."""
    if not USE_COLOR or not styles:
        return text
    return "".join(styles) + text + RESET


def banner(title: str) -> None:
    print(paint(OVERSEER_EYE, MAGENTA))
    print(paint(f"  THE LAST HACKATHON ON EARTH  //  {title}", BOLD, MAGENTA))
    print(paint("  " + "-" * (BOX_WIDTH - 4), DIM))


def info(message: str) -> None:
    print(paint("» ", CYAN) + message)


def success(message: str) -> None:
    print(paint("✔ " + message, GREEN))


def warn(message: str) -> None:
    print(paint("! " + message, YELLOW))


def error(message: str) -> None:
    print(paint("✘ " + message, RED, BOLD))


def status(message: str) -> None:
    print(paint("  " + message, DIM))


def box(title: str, lines, style: str = CYAN) -> None:
    """Draw a framed box with an optional title. Long lines are wrapped."""
    inner = BOX_WIDTH - 4
    out = [paint("╔" + "═" * (BOX_WIDTH - 2) + "╗", style)]
    if title:
        out.append(paint("║ " + title.center(inner) + " ║", style, BOLD))
        out.append(paint("╟" + "─" * (BOX_WIDTH - 2) + "╢", style))
    for line in lines:
        for piece in textwrap.wrap(line, inner) or [""]:
            out.append(paint("║ " + piece.ljust(inner) + " ║", style))
    out.append(paint("╚" + "═" * (BOX_WIDTH - 2) + "╝", style))
    print("\n".join(out))


def typewriter(text: str, style: str = "") -> None:
    """Print text letter by letter, like the Overseer is speaking."""
    wrapped = "\n".join(textwrap.wrap(text, BOX_WIDTH)) or text
    if not ANIMATE:
        print(paint(wrapped, style) if style else wrapped)
        return
    if USE_COLOR and style:
        sys.stdout.write(style)
    for char in wrapped:
        sys.stdout.write(char)
        sys.stdout.flush()
        time.sleep(TYPEWRITER_DELAY_SEC)
    sys.stdout.write((RESET if USE_COLOR else "") + "\n")


def dramatic_pause(message: str, seconds: float) -> None:
    """Print a message followed by slowly appearing dots."""
    sys.stdout.write(paint(message, MAGENTA))
    sys.stdout.flush()
    steps = int(seconds / PAUSE_STEP_SEC) if ANIMATE else 0
    for _ in range(steps):
        time.sleep(PAUSE_STEP_SEC)
        sys.stdout.write(paint(".", MAGENTA))
        sys.stdout.flush()
    print()


def show_verdict(headline: str, details, rationale: str, style: str, suspense_sec: float) -> None:
    """The big moment: pause, the eye opens, headline box, rationale typed out."""
    dramatic_pause("The Overseer is deliberating", suspense_sec)
    print(paint(OVERSEER_EYE, style))
    box(headline, details, style)
    typewriter("“" + rationale + "”", style)


def ask(prompt: str, default=None) -> str:
    """Read a line from the user. Empty input returns the default. EOFError propagates."""
    value = input(paint(prompt, BOLD)).strip()
    return value if value else (default or "")
