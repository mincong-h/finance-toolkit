"""Download exchange rates from Webstat, the statistical portal of the Bank of France.

Webstat publishes the euro reference rates of the European Central Bank (ECB), on each working
day. The export used here is public: it requires neither an account nor an API key. It is listed
on https://www.data.gouv.fr/datasets/webstat-exr-1
"""

import logging
from http.client import HTTPException
from io import BytesIO
from typing import List
from urllib.error import HTTPError
from urllib.request import urlopen

import numpy as np
import pandas as pd
from pandas import DataFrame, Series

TIMEOUT_SECONDS = 60


class WebstatError(Exception):
    pass


def series_url(currency: str) -> str:
    """Return the URL of the daily exchange rates of a currency against the euro, in CSV."""
    return (
        "https://webstat.banque-france.fr/export/csv/fr/catalogue/exr/"
        f"EXR.D.{currency}.EUR.SP00.A"
    )


def download_rates(currencies: List[str]) -> DataFrame:
    """Download the exchange rates of some currencies, for all the dates available.

    :param currencies: the codes of the currencies, e.g. ["USD", "CNY"]
    :return: the column "Date", and one column per currency: the value of 1 euro in this
        currency, missing when there is no rate, e.g. on weekends
    """
    if not currencies:
        raise WebstatError("No currency to download.")
    rates = [parse_rates(download(c), c) for c in currencies]
    return pd.concat(rates, axis=1).sort_index().rename_axis("Date").reset_index()


def download(currency: str) -> bytes:
    url = series_url(currency)
    logging.debug(f"Downloading {url}")
    try:
        with urlopen(url, timeout=TIMEOUT_SECONDS) as response:
            return response.read()
    except HTTPError as e:
        if e.code == 404:
            raise WebstatError(f"Webstat has no exchange rate for {currency!r}: {url}")
        raise WebstatError(f"Failed to download {url}: {e}")
    except (OSError, HTTPException) as e:  # e.g. no network, timeout, partial content
        raise WebstatError(f"Failed to download {url}: {e}")


def parse_rates(content: bytes, currency: str) -> Series:
    """Parse the export of a currency. It has one line per day, the latest first. For example,
    without the other columns:

        series_key;time_period;obs_value;OBS_STATUS
        EXR.D.USD.EUR.SP00.A;2024-01-02;1,0956;A
        EXR.D.USD.EUR.SP00.A;2024-01-01;;M
    """
    try:
        df = pd.read_csv(
            BytesIO(content),
            encoding="utf-8-sig",
            delimiter=";",
            decimal=",",
            usecols=["time_period", "obs_value"],
            dtype={"obs_value": float},
        )
        df["time_period"] = pd.to_datetime(df["time_period"], format="%Y-%m-%d")
        rates = df.set_index("time_period", verify_integrity=True)["obs_value"]
        if rates.index.hasnans:
            raise ValueError("missing date")
        # Balances are divided by the rates. A missing rate is valid, e.g. on weekends.
        invalid = rates[(rates <= 0) | np.isinf(rates)]
        if not invalid.empty:
            raise ValueError(
                f"invalid rate {invalid.iloc[0]} on {invalid.index[0]:%Y-%m-%d}"
            )
    except ValueError as e:
        raise WebstatError(f"Unexpected content in {series_url(currency)}: {e}")
    if rates.isna().all():
        raise WebstatError(f"No exchange rate in {series_url(currency)}")
    return rates.rename(currency)
