import logging
from abc import ABCMeta, abstractmethod
from pathlib import Path
from typing import List, Optional

import pandas as pd
from pandas import DataFrame

from .account import Account
from .models import AccountPath, Configuration, Summary, TxType

# Default category of the transactions not categorized by any auto-complete rule, to be categorized
# by the user later. Only expenses are analyzed by category, to know where the money is spent, so
# the transactions of other types keep an empty category instead, meaning undefined.
UNKNOWN_CATEGORY = "unknown"
UNCATEGORIZED_TYPES = [t.value for t in TxType if t != TxType.EXPENSE]

# Columns identifying a transaction in a monthly file, see `append_transactions()`.
TX_KEY = ["Date", "Label", "Amount"]
# Temporary column: rank of a transaction among the ones sharing the same `TX_KEY`.
TX_RANK = "_rank"


class Pipeline(metaclass=ABCMeta):
    def __init__(self, account: Account, cfg: Configuration):
        self.account = account
        self.cfg = cfg

    @abstractmethod
    def run(self, path: Path, summary: Summary) -> None:
        """
        Run pipeline

        :param path: the source path where data should be read
        :param summary: the summary containing results of different pipelines
        """


class TransactionPipeline(Pipeline, metaclass=ABCMeta):
    # Key of the bank in the configuration, in lower case letters and dashes, e.g.
    # "caisse-epargne", see `categorize.bank-categories`
    BANK = ""
    # Columns of the categories given by the bank in the downloaded files, the most specific
    # first, e.g. the sub-category, then the category. See `categorize.bank-categories` in the
    # configuration.
    BANK_CATEGORY_COLUMNS: List[str] = []

    def run(self, source: Path, summary: Summary, month: Optional[str] = None) -> None:
        """
        Run pipeline

        :param source: the source path where data should be read
        :param summary: the summary containing results of different pipelines
        :param month: the month of the transactions to write, in format YYYY-MM, e.g. "2026-11".
            The transactions of other months are skipped. Default: all months are written.
        """
        # read
        tx = self.read_new_transactions(source)

        # add custom columns if needed
        if "MainCategory" not in tx.columns:
            tx["MainCategory"] = UNKNOWN_CATEGORY
        if "SubCategory" not in tx.columns:
            tx["SubCategory"] = UNKNOWN_CATEGORY
        if "Type" not in tx.columns:
            tx["Type"] = ""

        summary.add_source(source)

        # process
        tx = self.guess_meta(tx)
        tx = self.apply_default_categories(tx)
        tx["Month"] = tx.Date.apply(lambda date: date.strftime("%Y-%m"))
        if month is not None:
            tx = tx[tx["Month"] == month]

        # write
        for m in tx["Month"].unique():
            d = self.cfg.root_dir / m
            d.mkdir(exist_ok=True)
            target = d / f"{m}.{self.account.filename}"
            self.append_transactions(target, tx[tx["Month"] == m])
            summary.add_target(target)

    @staticmethod
    def apply_default_categories(tx: DataFrame) -> DataFrame:
        """Clear the default category "unknown" of the transactions which are not expenses.

        The category "unknown/unknown" is set before guessing the type of the transactions. It
        marks expenses to be categorized by the user later, so that they can be merged without
        waiting. Other types, such as transfers and credits, are not analyzed by category, so their
        category is left empty. Transactions without type keep "unknown/unknown", as they may be
        expenses. Categories set by auto-complete rules are kept.
        """
        is_unknown = (tx["MainCategory"] == UNKNOWN_CATEGORY) & (
            tx["SubCategory"] == UNKNOWN_CATEGORY
        )
        rows = is_unknown & tx["Type"].isin(UNCATEGORIZED_TYPES)
        tx.loc[rows, "MainCategory"] = ""
        tx.loc[rows, "SubCategory"] = ""
        return tx

    def append_transactions(self, csv: Path, new_transactions: DataFrame):
        """Append new transactions to a CSV file, skipping the ones already in it.

        Downloads of overlapping periods contain the same transactions, so a transaction already
        in the file is not added again: the existing row is kept, with the type and categories that
        the user may have changed. A transaction is identified by its date, label and amount. As
        several transactions can share them, e.g. two identical payments in the same shop on the
        same day, they are also told apart by their rank among the transactions sharing them. So N
        such transactions in the new data are N rows in the file, not one.
        """
        df = new_transactions.copy()
        df[TX_RANK] = df.groupby(TX_KEY, dropna=False).cumcount()
        if csv.exists():
            existing = pd.read_csv(csv, parse_dates=["Date"])

            # keep backward compatibility: existing data don't have column "Currency"
            if "Currency" in existing.columns:
                logging.debug(f'Column "Currency" exists in file: {csv}, skip filling')
            else:
                logging.debug(
                    f'Column "Currency" does not exist in file: {csv}, filling it with the account currency'  # noqa
                )
                existing = existing.assign(
                    Currency=lambda row: self.account.currency_symbol
                )

            existing[TX_RANK] = existing.groupby(TX_KEY, dropna=False).cumcount()
            df = df.append(existing, sort=False)

        df = df.drop_duplicates(subset=TX_KEY + [TX_RANK], keep="last")
        df = df.sort_values(by=["Date", "Label"])
        df.to_csv(
            csv,
            columns=[
                "Date",
                "Label",
                "Amount",
                "Currency",
                "Type",
                "MainCategory",
                "SubCategory",
            ],
            index=None,
            date_format="%Y-%m-%d",
        )

    def guess_meta(self, df: DataFrame) -> DataFrame:
        """
        Guess metadata for transactions.

        :param df: the DataFrame for transactions
        :return: a DataFrame containing additional metadata
        """
        return df

    @abstractmethod
    def read_new_transactions(self, csv: Path) -> DataFrame:
        """
        Read new transactions from a CSV file, probably downloaded from internet. The
        implementation of this abstract method should return a data-frame containing the following
        fields, the order of the fields should be respected as well:

            1. "Date": pandas.Timestamp, required.
            2. "Label": string, required.
            3. "Amount": float, required.
            # TODO can we remove these fields?
            4. "Type": string, required.
            5. "MainCategory": string, required.
            6. "SubCategory": string, required.

        This allows merging transactions from different accounts in the downstream.

        :param csv: the path of the CSV file
        """
        pass


class NoopTransactionPipeline(TransactionPipeline):
    def run(self, source: Path, summary: Summary, month: Optional[str] = None) -> None:
        pass

    def read_new_transactions(self, csv: Path) -> DataFrame:
        pass


class BalancePipeline(Pipeline, metaclass=ABCMeta):
    def run(self, path: Path, summary: Summary):
        new_lines = self.read_new_balances(path)

        original_balance_file = self.cfg.root_dir / self.account.balance_filename
        original_balance_df = self.insert_balance(original_balance_file, new_lines)
        self.write_balance(original_balance_file, original_balance_df)

        summary.add_source(path)
        summary.add_target(original_balance_file)

    def read_balance(self, path: Path) -> DataFrame:
        logging.debug(f'Reading balance from {path}')
        df = pd.read_csv(path, parse_dates=["Date"])
        df = df[["Date", "Amount"]]
        df["Account"] = self.account.id
        df["AccountId"] = self.account.num
        df["AccountType"] = self.account.type
        return df

    def insert_balance(self, csv: Path, new_lines: DataFrame) -> DataFrame:
        logging.debug(f"Writing balance to {csv}")
        df = new_lines.copy()
        if csv.exists():
            existing = pd.read_csv(csv, parse_dates=["Date"])

            # keep backward compatibility: existing data don't have column "Currency"
            if "Currency" in existing.columns:
                logging.debug(f'Column "Currency" exists in file: {csv}, skip filling')
            else:
                logging.debug(
                    f'Column "Currency" does not exist in file: {csv}, filling it with the account currency: {self.account.currency_symbol}'  # noqa
                )
                existing = existing.assign(
                    Currency=lambda row: self.account.currency_symbol
                )

            df = df.append(existing, sort=False)

        df = df.drop_duplicates(subset=["Date"], keep="last")
        df = df.sort_values(by="Date")
        df = df.reset_index(drop=True)
        return df

    def write_balance(self, csv: Path, df: DataFrame) -> DataFrame:
        df.to_csv(csv, index=None, columns=["Date", "Amount", "Currency"], float_format="%.2f")

    @abstractmethod
    def read_new_balances(self, csv: Path) -> DataFrame:
        pass


class GeneralBalancePipeline(BalancePipeline):
    def run(self, path: Path, summary: Summary):
        pass

    def read_new_balances(self, csv: Path) -> DataFrame:
        pass


class AccountParser:
    def __init__(self, cfg: Configuration):
        self.accounts = cfg.as_dict()

    def parse_path(self, path: Path) -> Optional[AccountPath]:
        # balance: `balance.${account_id}.${currency}.csv`
        # transaction: `${year}-${month}.${account_id}.csv`
        parts = path.name.split(".")
        account_id = parts[1]
        if account_id in self.accounts:
            account = self.accounts[account_id]
            is_balance = path.name.startswith("balance.")
            if is_balance:
                currency = parts[2]
                is_original = account.currency_symbol == currency
            else:
                is_original = True

            return AccountPath(account=account,
                               path=path,
                               is_balance=is_balance,
                               is_original=is_original)
        return None

    def parse(self, path: Path) -> Account:
        # balance: `balance.${account_id}.${currency}.csv`
        # transaction: `${year}-${month}.${account_id}.csv`
        parts = path.name.split(".")
        account_id = parts[1]
        if account_id in self.accounts:
            return self.accounts[account_id]
        return Account(
            account_type="unknown",
            account_id="unknown",
            account_num="unknown",
            patterns=[r"unknown"],
            currency="EUR",
        )


class PipelineDataError(ValueError):
    def __init__(
        self,
        msg: str,
        path: Path,
        headers: str,
        pandas_error: ValueError,
        pandas_kwargs,
    ):
        self.msg = msg
        self.path = path
        self.headers = headers
        self.pandas_kwargs = pandas_kwargs
        self.pandas_error = pandas_error

    def __str__(self):
        return f"""\
{self.msg} Details:
  path={self.path}
  headers={self.headers}
  pandas_kwargs={self.pandas_kwargs}
  pandas_error={self.pandas_error}"""
