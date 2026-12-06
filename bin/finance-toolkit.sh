#!/bin/bash
#
# Wrapper script for running finance-toolkit CLI
#
# It always runs the source code checked out in this repository, wherever it is
# called from. So after pulling the latest changes (e.g. `git pull` on `main`),
# the next run uses them, without re-installing the package. Use `--version` to
# see the Git commit being run.
#
# Usage:
#   bin/finance-toolkit.sh move
#   bin/finance-toolkit.sh merge
#   bin/finance-toolkit.sh -X move  # with debug logging
#   bin/finance-toolkit.sh --version
#

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

source "$PROJECT_ROOT/venv/bin/activate"

# Import the package from the repository rather than a copy installed in the
# virtual environment (e.g. by `python setup.py install`), which may be outdated.
export PYTHONPATH="$PROJECT_ROOT${PYTHONPATH:+:$PYTHONPATH}"
exec python -m finance_toolkit "$@"
