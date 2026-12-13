"""Colors of the text printed by the interactive commands, e.g. the review of the command
`categorize`, so that the user tells apart its kinds at a glance:

- key: the name of a field or of a section, e.g. "Expression:"
- value: the value of a field, e.g. an expression, a reason, a transaction
- system: the messages and the questions of the command
- hint: what the user can type, e.g. "(y)", "[Y/u/n]", or a command to run

They are the basic colors of the terminal, so that its theme gives their shades, without bold nor
bright colors, which some light themes render in gray. The text has no color when the standard
output is not a terminal, e.g. a file, or when the environment variable NO_COLOR is set, see
https://no-color.org.
"""

import os
import re
import sys

# ANSI codes of the colors, chosen for a light background
KEY = "34"  # blue
VALUE = "32"  # green
SYSTEM = "36"  # cyan
HINT = "35"  # magenta

# The answers of a question: a letter between parentheses, e.g. "(y)", or the list of the
# answers between brackets, e.g. "[Y/u/n]"
ANSWERS = re.compile(r"\([a-z]\)|\[[^\]]*\]")
ESCAPE = re.compile(r"\033\[[0-9;]*m")


def is_terminal() -> bool:
    """Whether the standard output is a terminal."""
    return sys.stdout.isatty()


def enabled() -> bool:
    """Whether to color the text: the standard output is a terminal, and colors are not
    disabled."""
    return (
        is_terminal()
        and not os.environ.get("NO_COLOR")
        and os.environ.get("TERM") != "dumb"
    )


def paint(code: str, text: str) -> str:
    """Color the text, line by line, if colors are enabled."""
    if not enabled():
        return text
    return "\n".join(
        f"\033[{code}m{line}\033[0m" if line else line for line in text.split("\n")
    )


def key(text: str) -> str:
    return paint(KEY, text)


def value(text: str) -> str:
    return paint(VALUE, text)


def system(text: str) -> str:
    return paint(SYSTEM, text)


def hint(text: str) -> str:
    return paint(HINT, text)


def question(text: str) -> str:
    """Color a question asked to the user: its answers as hints, the rest as a system message.

    If the module readline is loaded, `input()` uses it to edit the answer: the colors are then
    marked as invisible, so that it knows the width of the question.
    """
    if not enabled():
        return text
    # The text around the answers, and the answers
    others = ANSWERS.split(text)
    answers = ANSWERS.findall(text) + [""]
    colored = "".join(system(o) + hint(a) for o, a in zip(others, answers))
    if "readline" in sys.modules:
        colored = ESCAPE.sub(lambda m: f"\001{m.group()}\002", colored)
    return colored
