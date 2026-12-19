import datetime
import sys
from http.client import IncompleteRead
from io import BytesIO
from urllib.error import HTTPError, URLError

import pytest

from finance_toolkit import webstat
from finance_toolkit.__main__ import main
from finance_toolkit.tx import update_rates
from finance_toolkit.webstat import WebstatError, download_rates, series_url

# In the export, lines are sorted by date in descending order, and rates are empty on the days
# without quotation. The file starts with a byte order mark (BOM).
HEADER = (
    "\ufeffseries_key;time_period;time_period_start;obs_value;title_fr;OBS_STATUS\r\n"
)
USD = (
    HEADER
    + """\
EXR.D.USD.EUR.SP00.A;2024-01-03;2024-01-03;1,0919;Dollar des Etats-Unis (USD);A\r
EXR.D.USD.EUR.SP00.A;2024-01-02;2024-01-02;1,0956;Dollar des Etats-Unis (USD);A\r
EXR.D.USD.EUR.SP00.A;2024-01-01;2024-01-01;;Dollar des Etats-Unis (USD);M\r
"""
)
# The history of this currency is shorter
CNY = (
    HEADER
    + """\
EXR.D.CNY.EUR.SP00.A;2024-01-03;2024-01-03;7,8057;Yuan renminbi chinois (CNY);A\r
EXR.D.CNY.EUR.SP00.A;2024-01-02;2024-01-02;7,8264;Yuan renminbi chinois (CNY);A\r
"""
)


@pytest.fixture()
def website(monkeypatch):
    """Fake the website: the response is the content of the page, or an error, by URL."""
    pages = {series_url("USD"): USD, series_url("CNY"): CNY}

    def urlopen(url, timeout):
        page = pages.get(url, HTTPError(url, 404, "Not Found", None, None))
        if isinstance(page, Exception):
            raise page
        return BytesIO(page.encode("utf-8"))

    monkeypatch.setattr(webstat, "urlopen", urlopen)
    monkeypatch.setattr(
        "finance_toolkit.exchange_rate.get_today",
        lambda: datetime.datetime(2024, 1, 4),
    )
    return pages


def test_update_rates(cfg, website, capsys):
    update_rates(cfg)

    assert (
        cfg.exchange_rate_csv_path.read_text()
        == """\
Date,USD,CNY
2024-01-01,,
2024-01-02,1.0956,7.8264
2024-01-03,1.0919,7.8057
2024-01-04,,
"""
    )
    assert (
        capsys.readouterr().out
        == f"""\
$$$ Summary $$$
---------------
2 files done (action: download).
---------------
Sources:
- https://webstat.banque-france.fr/export/csv/fr/catalogue/exr/EXR.D.CNY.EUR.SP00.A
- https://webstat.banque-france.fr/export/csv/fr/catalogue/exr/EXR.D.USD.EUR.SP00.A
Targets:
- {cfg.exchange_rate_csv_path}
Finished.
Latest rates:
- 1 EUR = 1.0919 USD (2024-01-03)
- 1 EUR = 7.8057 CNY (2024-01-03)
"""
    )


def test_update_rates_ignores_the_base_currency(cfg, website):
    cfg.exchange_rate_cfg.watched_currencies = ["EUR", "USD"]

    update_rates(cfg)

    header = cfg.exchange_rate_csv_path.read_text().splitlines()[0]
    assert header == "Date,USD"


@pytest.mark.parametrize(
    "page, message",
    [
        (HTTPError("", 404, "Not Found", None, None), "has no exchange rate for 'CNY'"),
        (HTTPError("", 503, "Unavailable", None, None), "HTTP Error 503: Unavailable"),
        (URLError("no network"), "no network"),
        (TimeoutError("timed out"), "timed out"),
        (IncompleteRead(b""), "IncompleteRead"),
        ("<html>Maintenance</html>", "Unexpected content"),
        ("", "Unexpected content"),
        (CNY.replace("7,8264", "n.c."), "Unexpected content"),
        (CNY.replace("2024-01-02", "02/01/2024"), "Unexpected content"),
        (CNY.replace("2024-01-02", "2024-01-03"), "Unexpected content"),
        (CNY.replace("A;2024-01-02;", "A;;"), "missing date"),
        (CNY.replace("7,8264", "0"), "invalid rate 0.0 on 2024-01-02"),
        (CNY.replace("7,8264", "-7,8264"), "invalid rate -7.8264 on 2024-01-02"),
        (CNY.replace("7,8264", "inf"), "invalid rate inf on 2024-01-02"),
        (HEADER, "No exchange rate"),
    ],
)
def test_update_rates_keeps_the_table_on_error(cfg, website, page, message):
    """The rates of USD are available but not those of CNY: nothing is written."""
    website[series_url("CNY")] = page
    before = cfg.exchange_rate_csv_path.read_text()

    with pytest.raises(WebstatError, match=message):
        update_rates(cfg)

    assert cfg.exchange_rate_csv_path.read_text() == before


def test_download_rates_without_currency():
    with pytest.raises(WebstatError, match="No currency"):
        download_rates([])


def test_main_update_rates(sample, website, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["finance-toolkit", "update-rates"])
    monkeypatch.setenv("FINANCE_ROOT", str(sample))

    main()

    assert (sample / "exchange-rate.csv").exists()


def test_main_update_rates_error(sample, website, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["finance-toolkit", "update-rates"])
    monkeypatch.setenv("FINANCE_ROOT", str(sample))
    website[series_url("USD")] = URLError("no network")

    with pytest.raises(SystemExit) as exc:
        main()

    assert str(exc.value).startswith("Failed to update the exchange rates: ")
    assert not (sample / "exchange-rate.csv").exists()
