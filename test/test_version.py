"""Test the version, including the Git commit of the code being run."""
import os
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from finance_toolkit import __version__
from finance_toolkit.version import (
    COMMIT_ENV_VAR,
    COMMIT_TIME_ENV_VAR,
    Commit,
    git_commit,
    version_string,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Committer date of the commits created by the tests
COMMIT_TIME = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
COMMIT_TIMESTAMP = "1704164645"


def git(cwd: Path, *args: str, date: datetime = COMMIT_TIME) -> str:
    result = subprocess.run(
        [
            "git",
            "-c", "user.name=Finance Toolkit",
            "-c", "user.email=test@example.com",
            "-c", "commit.gpgsign=false",
            *args,
        ],
        cwd=cwd,
        env={**os.environ, "GIT_COMMITTER_DATE": date.isoformat()},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def commit(repo: Path, message: str, date: datetime = COMMIT_TIME):
    git(repo, "commit", "--allow-empty", "--no-verify", "--quiet", "--message", message, date=date)


@pytest.fixture(autouse=True)
def no_commit_env_vars(monkeypatch):
    monkeypatch.delenv(COMMIT_ENV_VAR, raising=False)
    monkeypatch.delenv(COMMIT_TIME_ENV_VAR, raising=False)


@pytest.fixture()
def paris_time_zone(monkeypatch):
    """Use the time zone of Paris (UTC+1 in winter) as local time zone."""
    monkeypatch.setenv("TZ", "Europe/Paris")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


@pytest.fixture()
def repo(tmp_path):
    """A Git repository with one commit, having the package at its root, like this project."""
    (tmp_path / "finance_toolkit").mkdir()
    git(tmp_path, "init", "--quiet")
    commit(tmp_path, "Initial commit")
    return tmp_path


def test_git_commit_from_source(repo):
    assert git_commit(repo / "finance_toolkit") == Commit(
        hash=git(repo, "rev-parse", "--short", "HEAD"),
        time=COMMIT_TIME,
    )


def test_git_commit_follows_new_commits(repo):
    # Given the code at a first commit
    package_dir = repo / "finance_toolkit"
    old = git_commit(package_dir)

    # When a new commit is pulled
    commit(repo, "New feature", date=datetime(2024, 2, 3, 4, 5, 6, tzinfo=timezone.utc))

    # Then the new commit is reported
    new = git_commit(package_dir)
    assert new == Commit(
        hash=git(repo, "rev-parse", "--short", "HEAD"),
        time=datetime(2024, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
    )
    assert new.hash != old.hash


def test_git_commit_ignores_copy_installed_inside_repo(repo):
    # The commit of the repository does not describe a copy installed inside it, which may be
    # outdated, such as the one installed by `python setup.py install` in a virtual environment
    package_dir = repo / "venv" / "lib" / "python3.10" / "site-packages" / "finance_toolkit"
    package_dir.mkdir(parents=True)
    assert git_commit(package_dir) is None


def test_git_commit_outside_git_repo(tmp_path):
    package_dir = tmp_path / "finance_toolkit"
    package_dir.mkdir()
    assert git_commit(package_dir) is None


def test_git_commit_in_repo_without_commit(tmp_path):
    (tmp_path / "finance_toolkit").mkdir()
    git(tmp_path, "init", "--quiet")
    assert git_commit(tmp_path / "finance_toolkit") is None


def test_git_commit_without_git_installed(repo, monkeypatch):
    monkeypatch.setenv("PATH", str(repo / "empty"))
    assert git_commit(repo / "finance_toolkit") is None


def test_git_commit_from_env_vars_outside_git_repo(tmp_path, monkeypatch):
    # e.g. in the Docker image, built without the `.git` directory
    monkeypatch.setenv(COMMIT_ENV_VAR, "abc1234")
    monkeypatch.setenv(COMMIT_TIME_ENV_VAR, COMMIT_TIMESTAMP)
    assert git_commit(tmp_path) == Commit(hash="abc1234", time=COMMIT_TIME)


@pytest.mark.parametrize("timestamp", [None, "", "not-a-timestamp"])
def test_git_commit_from_env_vars_without_valid_time(tmp_path, monkeypatch, timestamp):
    monkeypatch.setenv(COMMIT_ENV_VAR, "abc1234")
    if timestamp is not None:
        monkeypatch.setenv(COMMIT_TIME_ENV_VAR, timestamp)
    assert git_commit(tmp_path) == Commit(hash="abc1234", time=None)


def test_git_commit_prefers_git_over_env_vars(repo, monkeypatch):
    monkeypatch.setenv(COMMIT_ENV_VAR, "abc1234")
    monkeypatch.setenv(COMMIT_TIME_ENV_VAR, "0")
    assert git_commit(repo / "finance_toolkit") == Commit(
        hash=git(repo, "rev-parse", "--short", "HEAD"),
        time=COMMIT_TIME,
    )


def test_git_commit_ignores_empty_env_var(tmp_path, monkeypatch):
    # e.g. in a Docker image built without the build arguments
    monkeypatch.setenv(COMMIT_ENV_VAR, "")
    monkeypatch.setenv(COMMIT_TIME_ENV_VAR, "")
    assert git_commit(tmp_path) is None


def test_commit_str_with_time():
    commit_time = datetime(2024, 1, 2, 4, 4, 5, tzinfo=timezone(timedelta(hours=1)))
    assert str(Commit("abc1234", commit_time)) == "abc1234, 2024-01-02 04:04:05 +0100"


def test_commit_str_without_time():
    assert str(Commit("abc1234")) == "abc1234"


def test_version_string_from_source_in_local_time(repo, paris_time_zone):
    commit_hash = git(repo, "rev-parse", "--short", "HEAD")
    assert (
        version_string(repo / "finance_toolkit")
        == f"finance-toolkit {__version__} (commit {commit_hash}, 2024-01-02 04:04:05 +0100)"
    )


def test_version_string_from_env_vars_in_local_time(tmp_path, monkeypatch, paris_time_zone):
    monkeypatch.setenv(COMMIT_ENV_VAR, "abc1234")
    monkeypatch.setenv(COMMIT_TIME_ENV_VAR, COMMIT_TIMESTAMP)
    assert (
        version_string(tmp_path)
        == f"finance-toolkit {__version__} (commit abc1234, 2024-01-02 04:04:05 +0100)"
    )


def test_version_string_without_commit(tmp_path):
    assert version_string(tmp_path) == f"finance-toolkit {__version__} (commit unknown)"


@pytest.fixture()
def head():
    """The current commit of this project."""
    if not (PROJECT_ROOT / ".git").exists():
        pytest.skip("not running from a Git checkout")
    timestamp = git(PROJECT_ROOT, "log", "-1", "--no-show-signature", "--format=%ct")
    return Commit(
        hash=git(PROJECT_ROOT, "rev-parse", "--short", "HEAD"),
        time=datetime.fromtimestamp(int(timestamp), timezone.utc).astimezone(),
    )


def test_version_string_of_this_project(head):
    assert (
        version_string(PROJECT_ROOT / "finance_toolkit")
        == f"finance-toolkit {__version__} (commit {head})"
    )


def test_wrapper_script_runs_source_code_from_any_directory(head, tmp_path):
    # The wrapper script runs the code checked out in this project, not a copy installed in the
    # virtual environment, so that the latest code is used after pulling changes
    if not (PROJECT_ROOT / "venv" / "bin" / "activate").exists():
        pytest.skip("virtual environment 'venv' not found in project")

    result = subprocess.run(
        [str(PROJECT_ROOT / "bin" / "finance-toolkit.sh"), "--version"],
        cwd=tmp_path,  # outside of the project
        capture_output=True,
        text=True,
        check=True,
    )

    assert result.stdout == f"finance-toolkit {__version__} (commit {head})\n"
