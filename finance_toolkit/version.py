"""Version of Finance Toolkit, including the Git commit of the code being run."""

import os
import subprocess
from pathlib import Path
from typing import Optional

from . import __version__

PACKAGE_DIR = Path(__file__).resolve().parent

# Environment variable providing the Git commit when the code does not run from a Git checkout,
# e.g. in the Docker image, where the `.git` directory is not available (see Dockerfile).
COMMIT_ENV_VAR = "FTK_GIT_COMMIT"


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True)
    return result.stdout.strip()


def git_commit(package_dir: Path = PACKAGE_DIR) -> Optional[str]:
    """Return the short hash of the Git commit of the code being run, or None if unknown.

    The commit is read from Git only if the package is the one located at the root of a Git
    repository, i.e. when running from source. A copy of the package installed somewhere inside
    the repository, such as `venv/lib/python3.10/site-packages/finance_toolkit`, may be outdated,
    so the commit of the repository does not describe it. Otherwise, the commit is read from the
    environment variable `FTK_GIT_COMMIT`.
    """
    try:
        toplevel = Path(_git(package_dir, "rev-parse", "--show-toplevel")).resolve()
        if toplevel == package_dir.resolve().parent:
            return _git(package_dir, "rev-parse", "--short", "HEAD")
    except (OSError, subprocess.CalledProcessError):
        # Git is not installed, the package is not in a Git repository, or there is no commit.
        pass
    return os.getenv(COMMIT_ENV_VAR) or None


def version_string(package_dir: Path = PACKAGE_DIR) -> str:
    """Return the version printed by `finance-toolkit --version`."""
    commit = git_commit(package_dir) or "unknown"
    return f"finance-toolkit {__version__} (commit {commit})"
