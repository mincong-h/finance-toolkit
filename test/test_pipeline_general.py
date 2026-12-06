from pathlib import Path

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from finance_toolkit.account import Account
from finance_toolkit.pipeline import GeneralBalancePipeline, TransactionPipeline


def test_read_balance(cfg, tmpdir):
    # Given
    account = Account(
        account_type="CHQ",
        account_id="anAccountId",
        account_num="anAccountNum",
        currency="EUR",
        patterns=[r"unknown"],
    )
    pipeline = GeneralBalancePipeline(account, cfg)
    csv = Path(tmpdir) / "my.csv"
    csv.write_text(
        """\
Date,Amount
2020-11-20,100.0
2020-11-21,99.0
"""
    )

    # When
    actual_balance_df = pipeline.read_balance(csv)

    # Then
    expected_balance_df = pd.DataFrame(
        columns=["Date", "Amount", "Account", "AccountId", "AccountType"],
        data=[
            (pd.Timestamp("2020-11-20"), 100.0, "anAccountId", "anAccountNum", "CHQ"),
            (pd.Timestamp("2020-11-21"), 99.0, "anAccountId", "anAccountNum", "CHQ"),
        ],
    )
    assert_frame_equal(actual_balance_df, expected_balance_df)


@pytest.mark.parametrize(
    "tx_type, category, expected",
    [
        # Not categorized by any auto-complete rule: only expenses are categorized by the user later
        ("expense", ("unknown", "unknown"), ("unknown", "unknown")),
        ("", ("unknown", "unknown"), ("unknown", "unknown")),  # type not guessed, may be an expense
        ("income", ("unknown", "unknown"), ("", "")),
        ("transfer", ("unknown", "unknown"), ("", "")),
        ("tax", ("unknown", "unknown"), ("", "")),
        ("credit", ("unknown", "unknown"), ("", "")),
        # Categorized by an auto-complete rule
        ("expense", ("food", "restaurant"), ("food", "restaurant")),
        ("transfer", ("saving", "monthly"), ("saving", "monthly")),
        ("transfer", ("", ""), ("", "")),  # rule without category, i.e. `cat: /`
    ],
)
def test_apply_default_categories(tx_type, category, expected):
    tx = pd.DataFrame(
        {"Type": [tx_type], "MainCategory": [category[0]], "SubCategory": [category[1]]}
    )

    actual = TransactionPipeline.apply_default_categories(tx)

    assert (actual.loc[0, "MainCategory"], actual.loc[0, "SubCategory"]) == expected
