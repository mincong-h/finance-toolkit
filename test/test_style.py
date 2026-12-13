import sys

import pytest

from finance_toolkit import style


def test_no_color_outside_of_a_terminal(monkeypatch):
    monkeypatch.delenv("NO_COLOR")

    assert not style.is_terminal()
    assert style.key("Action:") == "Action:"
    assert style.question("Save it (y)? [Y/n]: ") == "Save it (y)? [Y/n]: "


def test_colors_in_a_terminal(terminal):
    assert style.enabled()
    assert style.key("Action:") == "\033[34mAction:\033[0m"
    assert style.value("add rule 4") == "\033[32madd rule 4\033[0m"
    assert style.system("Saved.") == "\033[36mSaved.\033[0m"
    assert style.hint("[Y/u/n]") == "\033[35m[Y/u/n]\033[0m"


@pytest.mark.parametrize("name, value", [("NO_COLOR", "1"), ("TERM", "dumb")])
def test_colors_disabled(terminal, monkeypatch, name, value):
    monkeypatch.setenv(name, value)

    assert not style.enabled()
    assert style.key("Action:") == "Action:"


def test_colors_enabled_by_an_empty_no_color(terminal, monkeypatch):
    monkeypatch.setenv("NO_COLOR", "")

    assert style.enabled()


def test_color_line_by_line(terminal):
    assert style.value("Line 1.\n\nLine 2.") == (
        "\033[32mLine 1.\033[0m\n\n\033[32mLine 2.\033[0m"
    )


def test_question(terminal):
    assert style.question("Save it (y), or not (n)? [Y/n]: ") == (
        "\033[36mSave it \033[0m\033[35m(y)\033[0m\033[36m, or not \033[0m"
        "\033[35m(n)\033[0m\033[36m? \033[0m\033[35m[Y/n]\033[0m\033[36m: \033[0m"
    )


def test_question_without_answers(terminal):
    # Only a letter between parentheses is an answer
    assert style.question("How? (shared with Claude Code): ") == (
        "\033[36mHow? (shared with Claude Code): \033[0m"
    )


def test_question_with_readline(terminal, monkeypatch):
    monkeypatch.setitem(sys.modules, "readline", object())

    # The colors are invisible for readline, which computes the width of the question
    assert style.question("Save it? [Y/n]: ") == (
        "\001\033[36m\002Save it? \001\033[0m\002"
        "\001\033[35m\002[Y/n]\001\033[0m\002"
        "\001\033[36m\002: \001\033[0m\002"
    )
