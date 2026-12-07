import json
import os
import sys
from pathlib import Path

import pytest

from finance_toolkit.agent import AgentError, ClaudeCode

FAKE_CLAUDE = """\
#!{python}
import json, os, stat, sys
from pathlib import Path

stdin, devnull = os.fstat(0), os.stat(os.devnull)
log = {{
    "argv": sys.argv[1:],
    "cwd": os.getcwd(),
    "stdin": "devnull" if stat.S_ISCHR(stdin.st_mode) and stdin.st_rdev == devnull.st_rdev
    else "other",
}}
Path({log!r}).write_text(json.dumps(log))
sys.stdout.write({stdout!r})
sys.stderr.write({stderr!r})
sys.exit({code})
"""


def fake_claude(tmp_path: Path, stdout="", stderr="", code=0) -> Path:
    """Create a fake executable of Claude Code, logging its arguments into "claude.log"."""
    path = tmp_path / "claude"
    path.write_text(
        FAKE_CLAUDE.format(
            python=sys.executable,
            log=str(tmp_path / "claude.log"),
            stdout=stdout,
            stderr=stderr,
            code=code,
        )
    )
    path.chmod(0o755)
    return path


def result(**fields) -> str:
    return json.dumps(
        {"type": "result", "subtype": "success", "is_error": False, **fields}
    )


def test_run(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    schema = {"type": "object"}
    claude = fake_claude(tmp_path, stdout=result(structured_output={"changes": []}))

    output = ClaudeCode(str(claude)).run("Categorize", schema, workspace)

    assert output == {"changes": []}
    log = json.loads((tmp_path / "claude.log").read_text())
    assert Path(log["cwd"]).resolve() == workspace.resolve()
    assert log["argv"] == [
        "--print",
        "Categorize",
        "--output-format",
        "json",
        "--json-schema",
        '{"type": "object"}',
        "--restricted",
        "--strict-mcp-config",
        "--tools",
        "Read,Grep,Glob",
        "--no-session-persistence",
    ]


def test_run_keeps_stdin_for_the_user(tmp_path):
    claude = fake_claude(tmp_path, stdout=result(structured_output={}))
    # Given answers of the user in the standard input
    read, write = os.pipe()
    os.write(write, b"y\n")
    os.close(write)
    saved = os.dup(0)
    os.dup2(read, 0)
    try:
        ClaudeCode(str(claude)).run("Categorize", {}, tmp_path)
    finally:
        os.dup2(saved, 0)
        os.close(saved)
        os.close(read)

    # Then Claude Code does not get them
    log = json.loads((tmp_path / "claude.log").read_text())
    assert log["stdin"] == "devnull"


@pytest.mark.parametrize(
    "stdout, stderr, code, error",
    [
        ("", "Not logged in", 1, "Claude Code failed (exit code 1): Not logged in"),
        (
            result(is_error=True, result="Credit balance is too low"),
            "",
            1,
            "Claude Code failed (exit code 1): Credit balance is too low",
        ),
        (
            result(is_error=True, result="Reached the budget"),
            "",
            0,
            "Claude Code failed (exit code 0): Reached the budget",
        ),
        ("not json", "", 0, "Claude Code failed (exit code 0): not json"),
        (result(result="Done"), "", 0, "Claude Code returned no structured output:"),
    ],
)
def test_run_failure(tmp_path, stdout, stderr, code, error):
    claude = fake_claude(tmp_path, stdout=stdout, stderr=stderr, code=code)

    with pytest.raises(AgentError) as e:
        ClaudeCode(str(claude)).run("Categorize", {}, tmp_path)

    assert str(e.value).startswith(error)


def test_run_not_found(tmp_path):
    with pytest.raises(AgentError) as e:
        ClaudeCode(str(tmp_path / "missing")).run("Categorize", {}, tmp_path)

    assert str(e.value) == (
        f"Claude Code is not found: '{tmp_path}/missing'. Install it, or set its path in the"
        " option 'categorize.command' of finance-tools.yml."
    )
