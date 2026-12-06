import re
from pathlib import Path

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from finance_toolkit.caisse_epargne import (
    CaisseEpargneAccount,
    CaisseEpargneBalancePipeline,
    CaisseEpargneTransactionPipeline,
)
from finance_toolkit.models import Summary, TxType
from finance_toolkit.tx import TxCompletion


def test_caisse_epargne_account_pattern():
    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "12345678")
    assert account.match(Path("12345678_01112024_30112024.csv"))
    assert not account.match(Path("87654321_01112024_30112024.csv"))
    assert not account.match(Path("12345678.csv"))


def test_caisse_epargne_account_pattern_suffix():
    # Account number is a suffix of the full account number in the filename
    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "5678")
    # Should match files where the account number ends with the suffix
    assert account.match(Path("12345678_01112024_30112024.csv"))
    assert account.match(Path("99995678_01012025_31012025.csv"))
    # Should not match files where the suffix doesn't match
    assert not account.match(Path("12345679_01112024_30112024.csv"))
    assert not account.match(Path("56781234_01112024_30112024.csv"))


def test_caisse_epargne_transaction_pipeline_read_new_transactions(cfg):
    # The file is encoded in ISO-8859-1 with CRLF line endings, uses French dates (DD/MM/YYYY)
    # and decimal commas, and puts each amount in the column "Debit" or "Credit".
    csv = cfg.download_dir / "12345678_01112024_30112024.csv"

    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "12345678")
    cfg.accounts.append(account)
    actual = CaisseEpargneTransactionPipeline(account, cfg).read_new_transactions(csv)

    expected = pd.DataFrame(
        columns=["Date", "Label", "Amount", "Currency"],
        data=[
            (pd.Timestamp(d), label, amount, "EUR")
            for d, label, amount in [
                ("2024-11-28", "VIR INST JEAN DUPONT", 25.00),
                ("2024-11-25", "VIR LIVRET A", -200.00),
                ("2024-11-22", "VIR SEPA MARIE MARTIN", -30.00),
                ("2024-11-19", "CB CAFÉ DU MARCHÉ FACT 191124", -3.50),
                ("2024-11-19", "CB CAFÉ DU MARCHÉ FACT 191124", -3.50),
                ("2024-11-18", "PRLV SEPA DGFIP IMPOT", -150.00),
                ("2024-11-14", "CB SUPERMARCHE CENTRAL FACT 141124", -45.50),
                ("2024-11-13", "CB RESTAURANT ABC FACT 131124", -28.90),
                ("2024-11-11", "CB PHARMACIE DURAND FACT 111124", -12.30),
                ("2024-11-09", "VIR INST Employeur SA", 3500.00),
                ("2024-11-08", "ECHEANCE PRET 00000001", -650.00),
                ("2024-11-05", "RETRAIT DAB 05/11 PARIS", -40.00),
                ("2024-11-05", "PRLV ASSURANCE HABITATION", -89.00),
                ("2024-11-05", "PRLV SEPA OPERATEUR MOBILE", -9.99),
                ("2024-11-05", "PRLV SEPA OPERATEUR MOBILE", -9.99),
                ("2024-11-04", "COTISATION OFFRE GROUPEE", -2.00),
                # Operation date before the accounting date (02/11/2024)
                ("2024-10-31", "CHEQUE 0000001", -60.00),
                ("2024-10-31", "CB BOULANGERIE FACT 311024", -4.20),
                ("2024-11-01", "REGULARISATION DIVERSE", 5.00),
            ]
        ],
    )
    assert_frame_equal(actual[["Date", "Label", "Amount", "Currency"]], expected)


@pytest.mark.parametrize(
    "account_type, default_type",
    [
        ("CHQ", TxType.EXPENSE.value),
        ("LVA", ""),  # e.g. a savings account: unknown
    ],
)
def test_caisse_epargne_transaction_pipeline_guess_meta_types(
    cfg, account_type, default_type
):
    csv = cfg.download_dir / "12345678_01112024_30112024.csv"
    account = CaisseEpargneAccount(account_type, "test-CEP-XXX", "12345678")
    pipeline = CaisseEpargneTransactionPipeline(account, cfg)
    tx = pipeline.read_new_transactions(csv)
    tx["Type"] = ""

    actual = pipeline.guess_meta(tx)

    assert list(zip(actual["Type operation"], actual["Categorie"], actual["Type"])) == [
        # A transfer received from someone else than the employer
        ("Virement recu", "A categoriser - rentree d'argent", "transfer"),
        # A transfer to another account of the user
        ("Virement", "Transaction exclue", "transfer"),
        # A transfer sent to someone else: the type depends on the account
        ("Virement", "A categoriser - sortie d'argent", default_type),
        ("Carte bancaire", "Alimentation", "expense"),
        ("Carte bancaire", "Alimentation", "expense"),
        ("Prelevement", "Impots et taxes", "tax"),
        ("Carte bancaire", "Alimentation", "expense"),
        ("Carte bancaire", "Alimentation", "expense"),
        ("Carte bancaire", "Sante", "expense"),
        ("Virement recu", "Revenus et rentrees d'argent", "income"),
        ("Pret", "Logement - maison", "credit"),
        ("Retrait d'especes", "A categoriser - sortie d'argent", "expense"),
        ("Prelevement", "Logement", "expense"),
        ("Prelevement", "Shopping et services", "expense"),
        ("Prelevement", "Shopping et services", "expense"),
        ("Frais bancaires", "Banque et assurances", "expense"),
        ("Cheque", "A categoriser - sortie d'argent", "expense"),
        ("Carte bancaire", "Alimentation", "expense"),
        # An operation of another type: the type depends on the account
        ("Divers", "A categoriser - rentree d'argent", default_type),
    ]


def test_caisse_epargne_transaction_pipeline_guess_meta_autocomplete(cfg):
    raw = pd.DataFrame(
        columns=["Label", "Type operation", "Categorie"],
        data=[
            ("CB SUPERMARCHE CENTRAL", "Carte bancaire", "Alimentation"),
            ("CB RESTAURANT ABC", "Carte bancaire", "Alimentation"),
            ("PRLV ASSURANCE HABITATION", "Prelevement", "Transaction exclue"),
            ("VIR SEPA MARIE MARTIN", "Virement", "Transaction exclue"),
        ],
    ).assign(Type="", MainCategory="", SubCategory="")

    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "12345678")
    cfg.accounts.append(account)
    cfg.autocomplete.extend(
        [
            TxCompletion(
                tx_type="expense",
                main_category="food",
                sub_category="supermarket",
                regex=re.compile(r".*SUPERMARCHE.*"),
            ),
            TxCompletion(
                tx_type="expense",
                main_category="food",
                sub_category="restaurant",
                regex=re.compile(r".*RESTAURANT.*"),
            ),
            TxCompletion(
                tx_type="expense",
                main_category="housing",
                sub_category="insurance",
                regex=re.compile(r".*ASSURANCE.*"),
            ),
        ]
    )
    actual = CaisseEpargneTransactionPipeline(account, cfg).guess_meta(raw)

    cols = ["Label", "Type", "MainCategory", "SubCategory"]
    assert actual[cols].values.tolist() == [
        ["CB SUPERMARCHE CENTRAL", "expense", "food", "supermarket"],
        ["CB RESTAURANT ABC", "expense", "food", "restaurant"],
        # The rules take precedence over the type given by the bank
        ["PRLV ASSURANCE HABITATION", "expense", "housing", "insurance"],
        # No rule matches: the type given by the bank is used
        ["VIR SEPA MARIE MARTIN", "transfer", "", ""],
    ]


def test_caisse_epargne_transaction_pipeline_run(cfg):
    # Given a Caisse d'Epargne account and data to be integrated
    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "12345678")
    cfg.accounts.append(account)
    csv = cfg.download_dir / "12345678_01112024_30112024.csv"
    summary = Summary(cfg)
    pipeline = CaisseEpargneTransactionPipeline(account, cfg)

    # When running the pipeline
    pipeline.run(csv, summary)

    # Then the transactions are integrated into the files of the month of their operation date
    tx202410 = cfg.root_dir / "2024-10" / "2024-10.test-CEP-CHQ.csv"
    assert (
        tx202410.read_text()
        == """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-10-31,CB BOULANGERIE FACT 311024,-4.2,EUR,expense,unknown,unknown
2024-10-31,CHEQUE 0000001,-60.0,EUR,expense,unknown,unknown
"""
    )
    # And the identical transactions on the same day are all kept
    tx202411 = cfg.root_dir / "2024-11" / "2024-11.test-CEP-CHQ.csv"
    assert (
        tx202411.read_text()
        == """\
Date,Label,Amount,Currency,Type,MainCategory,SubCategory
2024-11-01,REGULARISATION DIVERSE,5.0,EUR,expense,unknown,unknown
2024-11-04,COTISATION OFFRE GROUPEE,-2.0,EUR,expense,unknown,unknown
2024-11-05,PRLV ASSURANCE HABITATION,-89.0,EUR,expense,unknown,unknown
2024-11-05,PRLV SEPA OPERATEUR MOBILE,-9.99,EUR,expense,unknown,unknown
2024-11-05,PRLV SEPA OPERATEUR MOBILE,-9.99,EUR,expense,unknown,unknown
2024-11-05,RETRAIT DAB 05/11 PARIS,-40.0,EUR,expense,unknown,unknown
2024-11-08,ECHEANCE PRET 00000001,-650.0,EUR,credit,,
2024-11-09,VIR INST Employeur SA,3500.0,EUR,income,,
2024-11-11,CB PHARMACIE DURAND FACT 111124,-12.3,EUR,expense,unknown,unknown
2024-11-13,CB RESTAURANT ABC FACT 131124,-28.9,EUR,expense,unknown,unknown
2024-11-14,CB SUPERMARCHE CENTRAL FACT 141124,-45.5,EUR,expense,unknown,unknown
2024-11-18,PRLV SEPA DGFIP IMPOT,-150.0,EUR,tax,,
2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown
2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown
2024-11-22,VIR SEPA MARIE MARTIN,-30.0,EUR,expense,unknown,unknown
2024-11-25,VIR LIVRET A,-200.0,EUR,transfer,,
2024-11-28,VIR INST JEAN DUPONT,25.0,EUR,transfer,,
"""
    )

    # And the summary is correct
    assert summary.sources == {csv}
    assert summary.targets == {tx202410, tx202411}


def test_caisse_epargne_balance_pipeline_run_does_nothing(cfg):
    """
    Caisse d'Epargne CSV exports don't contain balance information,
    so the balance pipeline should do nothing.
    """
    # Given a Caisse d'Epargne account and data file
    account = CaisseEpargneAccount("CHQ", "test-CEP-CHQ", "12345678")
    cfg.accounts.append(account)
    csv = cfg.download_dir / "12345678_01112024_30112024.csv"
    summary = Summary(cfg)
    pipeline = CaisseEpargneBalancePipeline(account, cfg)

    # When running the balance pipeline
    pipeline.run(csv, summary)

    # Then no balance file is created
    balance_file = cfg.root_dir / account.balance_filename
    assert not balance_file.exists()

    # And the summary is not updated (no sources or targets added)
    assert csv not in summary.sources
    assert len(summary.targets) == 0
