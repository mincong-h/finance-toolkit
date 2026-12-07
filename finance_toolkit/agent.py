"""Run a coding agent (Claude Code) in headless mode."""

import json
import logging
import subprocess
from pathlib import Path
from typing import Dict


class AgentError(Exception):
    pass


class ClaudeCode:
    """Claude Code, run in print mode (`claude -p`), see https://code.claude.com/docs.

    The agent can only read and search the files of its working directory: it cannot run commands,
    edit files, or access the web.
    """

    TOOLS = "Read,Grep,Glob"

    def __init__(self, command: str = "claude"):
        self.command = command

    def args(self, prompt: str, schema: Dict) -> list:
        return [
            self.command,
            "--print",
            prompt,
            "--output-format",
            "json",
            "--json-schema",
            json.dumps(schema),
            # No command, no web access, no settings, and file tools confined to the working
            # directory
            "--restricted",
            "--strict-mcp-config",
            "--tools",
            self.TOOLS,
            "--no-session-persistence",
        ]

    def run(self, prompt: str, schema: Dict, cwd: Path) -> Dict:
        """Run the agent in a directory, and return its structured output, following the schema.

        :param prompt: the task
        :param schema: the JSON schema of the output
        :param cwd: the working directory, containing the files that the agent can read
        """
        try:
            # Without the standard input, kept for the user: in print mode, Claude Code reads
            # it as part of the prompt
            process = subprocess.run(
                self.args(prompt, schema),
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
            )
        except FileNotFoundError:
            raise AgentError(
                f"Claude Code is not found: {self.command!r}. Install it, or set its path in"
                " the option 'categorize.command' of finance-tools.yml."
            )

        try:
            result = json.loads(process.stdout)
        except json.JSONDecodeError:
            result = None
        if (
            process.returncode != 0
            or not isinstance(result, dict)
            or result.get("is_error")
        ):
            details = result.get("result") if isinstance(result, dict) else None
            details = details or process.stderr.strip() or process.stdout.strip()
            raise AgentError(
                f"Claude Code failed (exit code {process.returncode}): {details}"
            )

        logging.debug(
            "Claude Code: %s turns, %s ms, %s USD",
            result.get("num_turns"),
            result.get("duration_ms"),
            result.get("total_cost_usd"),
        )
        if not isinstance(result.get("structured_output"), dict):
            raise AgentError(f"Claude Code returned no structured output: {result}")
        return result["structured_output"]
