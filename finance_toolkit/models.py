import os
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import List, Set, Dict, Optional, Pattern, Tuple, Union

from .account import Account


class TxType(str, Enum):
    # Credit is a trust provided by the bank which requires a reimbursement for
    # the totality of the amount and the associated interests. For example, it
    # can be a home mortgage loan.
    CREDIT = "credit"

    # Income is a compensation obtained via different activities, e.g.
    # work (salary, wage), investment. Usually, an income increases the asset
    # of the portfolio.
    INCOME = "income"

    # Expense is a transaction for purchases. Usually, an expense decreases
    # the asset of the portfolio.
    EXPENSE = "expense"

    # Transfer is a transaction for transferring money from one account to
    # another internally in the portfolio. In a family (multi-user) portfolio,
    # transferring money from one user's account to another is considered as
    # "transfer" because the family asset remains the same.
    TRANSFER = "transfer"

    # Tax is a transaction for paying tax. Usually, such transaction decreases
    # the asset of the portfolio.
    #
    # Tax is not considered as an "expense" because paying tax is an obligation
    # and not an option. Also because some income taxes are invisible in our
    # system since they had been deducted before the salary arrived
    # (prélèvement à la source). Tax is not considered as a (negative) "income"
    # because it may not be related to income, such as property tax and
    # residence tax. So the best choice is to use a dedicated type right now.
    TAX = "tax"

    @staticmethod
    def values() -> Set[str]:
        return {m.value for m in TxType}


@dataclass(frozen=True)
class Category:
    """A category of the expenses, declared in the section `categories` of finance-tools.yml."""

    # The main category and the sub-category, as "main/sub", e.g. "food/restaurant"
    name: str
    # What the category contains, on one or several paragraphs, to categorize the transactions,
    # e.g. by Claude Code with the command `categorize`. Optional.
    desc: str = ""

    @staticmethod
    def load(raw) -> "Category":
        """
        Load a category from the configuration, declared in YAML as follows:

        .. code-block:: yaml

            name: food/restaurant
            desc: |-
              Meals and drinks in restaurants, cafés and bars, including take-away.

        :param raw: the category, as a dictionary
        :return: a new category
        """
        if not isinstance(raw, dict) or not isinstance(raw.get("name"), str):
            raise ValueError(
                f"Invalid category {raw!r}: expected an object with a name and a description,"
                " e.g. {name: food/restaurant, desc: Meals in restaurants.}"
                " See finance-tools.sample.yml."
            )
        unknown = sorted(set(raw) - {"name", "desc"})
        if unknown:
            raise ValueError(
                f"Invalid category {raw['name']!r}: unknown field(s) {', '.join(unknown)},"
                " expected name and desc."
            )
        return Category(name=raw["name"], desc=str(raw.get("desc") or "").strip())


@dataclass
class TxCompletion:
    regex: Pattern
    tx_type: str
    main_category: str
    sub_category: str
    # Why the rule exists, optional
    desc: str = ""

    def match(self, label: str):
        return self.regex.match(label)

    @staticmethod
    def load(pattern: Dict) -> "TxCompletion":
        """
        Load pattern from configuration. A pattern is a dictionary, declared in YAML as follows:

        .. code-block:: yaml

            expr: '.*FLUNCH.*'
            type: expense
            cat: food/restaurant
            desc: Optional description about this matching pattern. We go to Flunch regularly.

        :param pattern: dictionary for the auto-completion
        :return: a new completion
        """
        return TxCompletion(
            regex=re.compile(pattern["expr"]),
            tx_type=pattern["type"],
            main_category=pattern["cat"].split("/")[0],
            sub_category=pattern["cat"].split("/")[1],
            desc=str(pattern.get("desc") or ""),
        )


@dataclass
class AccountPath:
    account: Account
    path: Path
    is_balance: bool
    is_original: bool

    @property
    def is_currency_conversion_needed(self) -> bool:
        return self.is_original and self.account.is_currency_conversion_needed


@dataclass
class ExchangeRateConfig:
    watched_currencies: List[str]

    @property
    def base_currency(self) -> str:
        # note: the base currency is not configurable, it can only be euro for now
        return "EUR"


@dataclass
class CategorizeConfig:
    """Configuration of the command `categorize`, see docs/categorize.md."""

    # Executable of Claude Code, the coding agent improving the auto-complete rules.
    command: str = "claude"
    # Default category of a transaction by the category given by its bank, by key of the bank,
    # e.g. {"caisse-epargne": {"Restauration rapide": "food/restaurant"}}: proposed when Claude
    # Code proposes none, e.g. for a label made of references only.
    bank_categories: Dict[str, Dict[str, str]] = field(default_factory=dict)

    @staticmethod
    def load(raw: Optional[Dict]) -> "CategorizeConfig":
        raw = raw or {}
        # Only an empty section has no default category: other values are invalid
        bank_categories = raw.get("bank-categories")
        if bank_categories is None:
            bank_categories = {}
        if not isinstance(bank_categories, dict) or not all(
            d is None or isinstance(d, dict) for d in bank_categories.values()
        ):
            raise ValueError(
                "Invalid categorize.bank-categories: expected the default categories by"
                " bank, then by category of the bank."
            )
        return CategorizeConfig(
            command=os.path.expanduser(str(raw.get("command", "claude"))),
            bank_categories={
                str(bank): {str(k): str(v) for k, v in (defaults or {}).items()}
                for bank, defaults in bank_categories.items()
            },
        )

    def default_category(
        self, bank: str, bank_categories: List[str]
    ) -> Optional[Tuple[str, str]]:
        """Return the default category of a transaction, by the categories given by its bank.

        :param bank: the key of the bank, e.g. "caisse-epargne"
        :param bank_categories: the categories of the bank, the most specific first, e.g. the
            sub-category, then the category
        :return: the category of the bank which has a default category, and this category
        """
        defaults = self.bank_categories.get(bank, {})
        for bank_category in bank_categories:
            if bank_category in defaults:
                return bank_category, defaults[bank_category]
        return None


class Configuration:
    """
    Type-safe representation of the user configuration.
    """

    def __init__(
        self,
        accounts: List[Account],
        categories: List[Category],
        categories_to_rename: Dict[str, str],
        autocomplete: List[TxCompletion],
        download_dir: Path,
        root_dir: Path,
        exchange_rate_cfg: ExchangeRateConfig,
        categorize_cfg: Optional[CategorizeConfig] = None,
        cfg_path: Optional[Path] = None,
    ):
        self.accounts: List[Account] = accounts
        # The categories, by name
        self.category_dict: Dict[str, Category] = {c.name: c for c in categories}
        self.categories_to_rename = categories_to_rename
        self.autocomplete: List[TxCompletion] = autocomplete
        self.download_dir: Path = download_dir
        self.root_dir: Path = root_dir
        self.exchange_rate_cfg: ExchangeRateConfig = exchange_rate_cfg
        self.categorize_cfg: CategorizeConfig = categorize_cfg or CategorizeConfig()
        # Path of the configuration file, default: finance-tools.yml in the root directory
        self.cfg_path: Path = cfg_path or root_dir / "finance-tools.yml"

    def as_dict(self) -> Dict[str, Account]:
        return {a.id: a for a in self.accounts}

    def categories(self, cat_filter=lambda x: True) -> List[str]:
        """
        Gets configured categories.

        :param cat_filter: optional category filter, default to no-op filter (do nothing)
        :return: categories without duplicate, order is guaranteed
        """
        return sorted(c for c in filter(cat_filter, self.category_dict))

    @property
    def exchange_rate_csv_path(self) -> Path:
        return self.root_dir / "exchange-rate.csv"

    @property
    def exchange_rate_currencies(self) -> List[str]:
        return self.exchange_rate_cfg.watched_currencies


class Summary:
    def __init__(self, cfg: Configuration, action: str = "copy"):
        self.source_dir = cfg.download_dir
        self.sources = set()
        self.targets = set()
        self.action = action

    def add_target(self, target: Path) -> None:
        self.targets.add(target)

    def add_source(self, source: Union[Path, str]) -> None:  # path or URL
        self.sources.add(source)

    def __repr__(self) -> str:
        if self.sources:
            s = "\n".join([f"- {s}" for s in sorted(self.sources)])
            t = "\n".join([f"- {t}" for t in sorted(self.targets)])
            return f"""\
$$$ Summary $$$
---------------
{len(self.sources)} files done (action: {self.action}).
---------------
Sources:
{s}
Targets:
{t}
Finished."""
        else:
            return f"""\
$$$ Summary $$$
---------------
No CSV found in "{self.source_dir}".
---------------
Finished."""
