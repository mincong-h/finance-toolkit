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


class SimpleTransactionPipeline(TransactionPipeline):
    def read_new_transactions(self, csv: Path) -> pd.DataFrame:
        raise NotImplementedError


def new_tx(*rows) -> pd.DataFrame:
    """Create expenses from tuples (date, label, amount, category), the category being used as
    both the main category and the sub-category."""
    return pd.DataFrame(
        columns=[
            "Date",
            "Label",
            "Amount",
            "Currency",
            "Type",
            "MainCategory",
            "SubCategory",
        ],
        data=[(pd.Timestamp(d), lb, a, "EUR", "expense", c, c) for d, lb, a, c in rows],
    )


@pytest.fixture()
def simple_pipeline(cfg):
    account = Account("CHQ", "anAccountId", "anAccountNum", [r"unknown"], "EUR")
    return SimpleTransactionPipeline(account, cfg)


def test_append_transactions_keeps_identical_transactions(simple_pipeline, tmpdir):
    # Given two identical payments on the same day, e.g. two coffees in the same café
    csv = Path(tmpdir) / "2024-11.anAccountId.csv"
    tx = new_tx(
        ("2024-11-19", "CB CAFE DU MARCHE", -3.5, "unknown"),
        ("2024-11-19", "CB CAFE DU MARCHE", -3.5, "unknown"),
        ("2024-11-20", "CB CAFE DU MARCHE", -3.5, "unknown"),
    )

    # When appending them to a new file
    simple_pipeline.append_transactions(csv, tx)

    # Then they are all written
    assert (
        csv.read_text()
        == """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,unknown,unknown
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,unknown,unknown
2024-11-20,CB CAFE DU MARCHE,-3.5,EUR,expense,unknown,unknown
"""
    )


def test_append_transactions_overlapping_download(simple_pipeline, tmpdir):
    # Given a file containing one of two identical payments, categorized by the user: the second
    # one was not downloaded yet
    csv = Path(tmpdir) / "2024-11.anAccountId.csv"
    csv.write_text(
        """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,food,cafe
2024-11-20,CB BOULANGERIE,-4.2,EUR,expense,food,bakery
"""
    )

    # When appending a new download containing both payments, twice: the import is idempotent
    tx = new_tx(
        ("2024-11-19", "CB CAFE DU MARCHE", -3.5, "unknown"),
        ("2024-11-19", "CB CAFE DU MARCHE", -3.5, "unknown"),
        ("2024-11-21", "CB LIBRAIRIE", -12.0, "unknown"),
    )
    simple_pipeline.append_transactions(csv, tx)
    simple_pipeline.append_transactions(csv, tx)

    # Then only the missing payment is added, the existing rows are kept as they are
    assert (
        csv.read_text()
        == """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,unknown,unknown
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,food,cafe
2024-11-20,CB BOULANGERIE,-4.2,EUR,expense,food,bakery
2024-11-21,CB LIBRAIRIE,-12.0,EUR,expense,unknown,unknown
"""
    )


def test_append_transactions_keeps_existing_identical_transactions(
    simple_pipeline, tmpdir
):
    # Given a file containing two identical payments
    csv = Path(tmpdir) / "2024-11.anAccountId.csv"
    content = """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,food,cafe
2024-11-19,CB CAFE DU MARCHE,-3.5,EUR,expense,food,cafe
"""
    csv.write_text(content)

    # When appending a download containing only one of them, e.g. a download starting that day
    simple_pipeline.append_transactions(
        csv, new_tx(("2024-11-19", "CB CAFE DU MARCHE", -3.5, "unknown"))
    )

    # Then no row is removed
    assert csv.read_text() == content
