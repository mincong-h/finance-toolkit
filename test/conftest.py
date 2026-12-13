import sys
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import pytest

from finance_toolkit import style
from finance_toolkit.tx import Configuration
from finance_toolkit.models import ExchangeRateConfig


@pytest.fixture(autouse=True)
def no_color(monkeypatch):
    """Print the text without colors, even when the tests run in a terminal."""
    monkeypatch.setenv("NO_COLOR", "1")


@pytest.fixture()
def terminal(monkeypatch):
    """Print the text with colors, as in a terminal."""
    monkeypatch.setattr(style, "is_terminal", lambda: True)
    monkeypatch.delenv("NO_COLOR")
    monkeypatch.setenv("TERM", "xterm-256color")
    monkeypatch.delitem(sys.modules, "readline", raising=False)


@pytest.fixture(scope="session")
def location():
    """Return the parent folder containing test files.
    It will last for the entire test session as there is
    no need to recompute the path inbetween tests.
    """
    return Path(__file__).parent


@pytest.fixture()
def sample(location):
    """Return a temporary configuration folder using the sample configuration file."""
    file = location.parent / "finance-tools.sample.yml"
    with TemporaryDirectory() as tmp:
        dst = Path(tmp) / "finance-tools.yml"
        copyfile(file, dst)
        yield Path(tmp)


@pytest.fixture()
def cfg(tmpdir, location):
    """Instantiate a Configuration class using temporary folder and test folder.
    A new object is created for each and every test function.
    """
    source_dir = location / "download"
    target_dir = Path(tmpdir) / "finance"
    target_dir.mkdir()

    exchange_rate_path = target_dir / "exchange-rate.csv"
    exchange_rate_path.write_text(
        """\
Date,USD,CNY
2024-01-01,,
2024-01-02,1.0956,7.8264
2024-01-03,1.0919,7.8057
2024-01-04,1.0953,7.833
2024-01-05,1.0921,7.813
"""
    )

    return Configuration(
        accounts=[],
        categories=[],
        categories_to_rename={},
        autocomplete=[],
        download_dir=source_dir,
        root_dir=target_dir,
        exchange_rate_cfg=ExchangeRateConfig(watched_currencies=["USD", "CNY"]),
    )


@pytest.fixture(autouse=True)
def no_agent(monkeypatch):
    """Claude Code is not found by default, even if installed: the command `move` does not offer
    to categorize the transactions with it."""
    monkeypatch.setattr(
        "finance_toolkit.categorize.agent_available", lambda command: False
    )


@pytest.fixture(autouse=True)
def no_warnings(recwarn):
    """Fail on warning."""

    yield

    warnings = []
    for warning in recwarn:  # pragma: no cover
        warn = f"{warning.filename}:{warning.lineno} {warning.message}"
        warnings.append(warn)
        print(warn)

    assert not warnings
