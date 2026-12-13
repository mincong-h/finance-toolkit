import re
from abc import ABCMeta
from datetime import datetime
from pathlib import Path
from typing import Tuple

import pandas as pd
from pandas import DataFrame, Series

from .account import Account
from .models import Configuration, Summary, TxType
from .pipeline import Pipeline, TransactionPipeline, BalancePipeline, PipelineDataError


class CaisseEpargneAccount(Account):
    def __init__(
        self,
        account_type: str,
        account_id: str,
        account_num: str,
        currency: str = "EUR",
    ):
        super().__init__(
            account_type=account_type,
            account_id=account_id,
            account_num=account_num,
            currency=currency,
            patterns=[
                # e.g. "123456789_01112025_07122025.csv"
                # format: {account}_{startDate}_{endDate}.csv
                # where dates are DDMMYYYY (start and end of operations period)
                # account_num is the suffix of the full account number, e.g. "6789"
                # matches any digits before the suffix
                "\\d*%s_\\d{8}_\\d{8}\\.csv"
                % re.escape(account_num)
            ],
        )


class CaisseEpargnePipeline(Pipeline, metaclass=ABCMeta):
    def __init__(self, account: CaisseEpargneAccount, cfg: Configuration):
        super().__init__(account, cfg)
        self.account: CaisseEpargneAccount = account

    def read_raw(self, csv: Path) -> Tuple[DataFrame, DataFrame]:
        kwargs = {
            "date_parser": lambda s: datetime.strptime(s, "%d/%m/%Y"),
            "decimal": ",",
            "delimiter": ";",
            "encoding": "ISO-8859-1",
            "parse_dates": [
                "Date de comptabilisation",
                "Date operation",
                "Date de valeur",
            ],
            "skipinitialspace": True,
        }
        try:
            tx_df = pd.read_csv(csv, **kwargs)
        except ValueError as e:
            with csv.open(encoding=kwargs["encoding"]) as f:
                headers = next(f).strip()
            raise PipelineDataError(
                msg="Failed to read new Caisse d'Epargne data.",
                path=csv,
                headers=headers,
                pandas_kwargs=kwargs,
                pandas_error=e,
            )

        tx_df.rename(
            columns={
                "Date operation": "Date",
                "Libelle operation": "Label",
            },
            inplace=True,
        )

        # Combine Debit and Credit columns into Amount
        # Debit contains negative values for expenses, Credit contains positive values for income
        tx_df["Amount"] = tx_df["Debit"].fillna(tx_df["Credit"])

        # Caisse d'Epargne only supports EUR
        tx_df["Currency"] = "EUR"

        return pd.DataFrame(), tx_df


class CaisseEpargneTransactionPipeline(CaisseEpargnePipeline, TransactionPipeline):
    COMPANY = "Caisse d'Epargne"
    BANK_CATEGORY_COLUMNS = ["Sous categorie", "Categorie"]

    # Type of the transactions in the categories of the bank (column "Categorie") which tell it
    # without doubt. The other categories are about what the money is spent on, not the type.
    CATEGORY_TYPES = {
        # The transfers between the accounts of the customer are excluded from the budget.
        "Transaction exclue": TxType.TRANSFER.value,
        "Revenus et rentrees d'argent": TxType.INCOME.value,
        "Impots et taxes": TxType.TAX.value,
    }

    # Type of the transactions by type of operation (column "Type operation"), when the category
    # does not tell it. Outgoing transfers ("Virement") are not mapped, as they can be expenses,
    # e.g. a rent, as well as transfers to another account of the user.
    OPERATION_TYPES = {
        "Carte bancaire": TxType.EXPENSE.value,
        "Cheque": TxType.EXPENSE.value,
        "Frais bancaires": TxType.EXPENSE.value,
        "Prelevement": TxType.EXPENSE.value,
        "Pret": TxType.CREDIT.value,
        "Retrait d'especes": TxType.EXPENSE.value,
        # A salary is categorized as income by the bank, see CATEGORY_TYPES.
        "Virement recu": TxType.TRANSFER.value,
    }

    def guess_type(self, row: Series) -> str:
        """Guess the type of a transaction from its category and its type of operation, given by
        the bank. Otherwise, the type depends on the account: expense for a checking account
        (CHQ), unknown (empty) for the others."""
        if row["Categorie"] in self.CATEGORY_TYPES:
            return self.CATEGORY_TYPES[row["Categorie"]]
        if row["Type operation"] in self.OPERATION_TYPES:
            return self.OPERATION_TYPES[row["Type operation"]]
        return TxType.EXPENSE.value if self.account.type == "CHQ" else ""

    def guess_meta(self, df: DataFrame) -> DataFrame:
        for i, row in df.iterrows():
            df.loc[i, "Type"] = self.guess_type(row)

            # Auto-complete rules take precedence
            for c in self.cfg.autocomplete:
                if c.match(row.Label):
                    df.loc[i, "Type"] = c.tx_type
                    df.loc[i, "MainCategory"] = c.main_category
                    df.loc[i, "SubCategory"] = c.sub_category
                    break
        return df

    def read_new_transactions(self, csv: Path) -> DataFrame:
        _, tx = self.read_raw(csv)
        return tx


class CaisseEpargneBalancePipeline(CaisseEpargnePipeline, BalancePipeline):
    def run(self, path: Path, summary: Summary) -> None:
        # Caisse d'Epargne CSV exports don't contain balance information,
        # so this pipeline does nothing.
        pass

    def read_new_balances(self, csv: Path) -> DataFrame:
        balances, _ = self.read_raw(csv)
        return balances
