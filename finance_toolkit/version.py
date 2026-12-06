"""Version of Finance Toolkit, including the Git commit of the code being run."""

import os
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from . import __version__

PACKAGE_DIR = Path(__file__).resolve().parent

# Environment variables providing the Git commit when the code does not run from a Git checkout,
# e.g. in the Docker image, where the `.git` directory is not available (see Dockerfile).
COMMIT_ENV_VAR = "FTK_GIT_COMMIT"  # short hash
COMMIT_TIME_ENV_VAR = "FTK_GIT_COMMIT_TIME"  # Unix timestamp of the committer date


@dataclass(frozen=True)
class Commit:
    hash: str  # short hash
    time: Optional[datetime] = None  # committer date, in the local time zone

    def __str__(self) -> str:
        if self.time is None:
            return self.hash
        return f"{self.hash}, {self.time:%Y-%m-%d %H:%M:%S}"


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True)
    return result.stdout.strip()


def _local_time(timestamp: Optional[str]) -> Optional[datetime]:
    """Convert a Unix timestamp into a datetime in the local time zone, or None if invalid."""
    try:
        return datetime.fromtimestamp(int(timestamp), timezone.utc).astimezone()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def git_commit(package_dir: Path = PACKAGE_DIR) -> Optional[Commit]:
    """Return the Git commit of the code being run, or None if unknown.

    The commit is read from Git only if the package is the one located at the root of a Git
    repository, i.e. when running from source. A copy of the package installed somewhere inside
    the repository, such as `venv/lib/python3.10/site-packages/finance_toolkit`, may be outdated,
    so the commit of the repository does not describe it. Otherwise, the commit is read from the
    environment variables `FTK_GIT_COMMIT` and `FTK_GIT_COMMIT_TIME`.
    """
    try:
        toplevel = Path(_git(package_dir, "rev-parse", "--show-toplevel")).resolve()
        if toplevel == package_dir.resolve().parent:
            log = _git(package_dir, "log", "-1", "--no-show-signature", "--format=%h %ct")
            commit_hash, timestamp = log.split()
            return Commit(commit_hash, _local_time(timestamp))
    except (OSError, ValueError, subprocess.CalledProcessError):
        # Git is not installed, the package is not in a Git repository, or there is no commit.
        pass

    commit_hash = os.getenv(COMMIT_ENV_VAR)
    if not commit_hash:
        return None
    return Commit(commit_hash, _local_time(os.getenv(COMMIT_TIME_ENV_VAR)))


def version_string(package_dir: Path = PACKAGE_DIR) -> str:
    """Return the version printed by `finance-toolkit --version`."""
    commit = git_commit(package_dir)
    return f"finance-toolkit {__version__} (commit {commit or 'unknown'})"
