"""Categorize the uncategorized transactions with a coding agent, one at a time, and persist the
categories of the recurring merchants into the auto-complete rules, see docs/categorize.md.

1. Collect the uncategorized transactions (category "unknown/unknown") of the monthly files, and
   categorize those that the existing rules match.
2. For each other transaction, ask the agent its type and its category, and, if its merchant is
   clearly identified and likely to recur, a rule giving them to the next transactions: a new
   expression for a rule, or a new rule. The agent gets the data similar to the transaction: the
   transactions already categorized, the rules, and the details given by the banks.
3. The user accepts the categorization, chooses another category, or gives more information
   about the transaction: the agent then proposes a categorization again.
4. Check the rule against all the transactions, and reject it if it changes the category of a
   categorized transaction, or does not give the accepted category to the transaction. The user
   saves the rule, updates it with an instruction for the agent, or categorizes the transaction
   without rule.
5. Categorize the transactions of the label in the monthly files at once, and those that the rule
   matches; write the rule into the configuration file, keeping its formatting and comments.
"""

import csv
import io
import json
import logging
import math
import re
import shutil
import sys
import tempfile
import textwrap
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple

import pandas as pd
import yaml
from pandas import DataFrame

from . import style
from .agent import AgentError, ClaudeCode
from .models import Category, Configuration, TxCompletion, TxType
from .pipeline import UNKNOWN_CATEGORY
from .pipeline_factory import PipelineFactory

# Type, main category and sub-category given to a transaction
Outcome = Tuple[str, str, str]

# Ask a question to the user, and return the answer, like `input()`
Ask = Callable[[str], str]

STANDARD_COLUMNS = {
    "Date",
    "Label",
    "Amount",
    "Currency",
    "Type",
    "MainCategory",
    "SubCategory",
    "Month",
}

# Proposals asked to the agent for a transaction: a first one, and another one if it is rejected
ATTEMPTS = 2

# Transactions listed with a proposal, at most
MAX_LISTED = 10

# Categories that the agent can give for the user to choose from, when it has no proposal, at most
MAX_CANDIDATES = 5

# Width of the descriptions, and of the other texts wrapped on several lines
TEXT_WIDTH = 80

# Words of the labels too generic to link transactions
GENERIC_WORDS = set(
    # Types of operation
    "AVOIR CARD CARTE CHEQUE CHQ COTIS COTISATION DAB ECHEANCE EMIS FACT FACTURE FRAIS INST"
    " PAIEMENT PAYMENT PAYMENTS PRLV RECU REMISE RETRAIT SEPA TRANSFER VIR VIREMENT"
    # Fields of the SEPA labels, e.g. "PRLV SEPA X ECH/011124 ID EMETTEUR/FR00 MDT/12 LIB/Y"
    " CPTE COMPTE ECH EMETTEUR LIB MDT MOTIF REF REFBEN REFDO VOTRE"
    # Legal forms, places, months, and other common words
    " CIE EURL SARL SAS EUR EUROPE FRA FRANCE WWW COM"
    " JANVIER FEVRIER MARS AVRIL MAI JUIN JUILLET AOUT SEPTEMBRE OCTOBRE NOVEMBRE DECEMBRE"
    " AVEC DES FROM LES PAR POUR SUR THE VERS".split()
)

# A word of more labels than this share, and this number, is generic too, e.g. a city
GENERIC_SHARE = 0.05
GENERIC_MIN_LABELS = 50

# Length of a word truncated by a bank, at least, e.g. "YOUTU" for "YOUTUBE"
MIN_TRUNCATED = 4

# Data shared with the agent for a transaction, at most: similar uncategorized transactions,
# categorized labels, per rule or category and in total, and rules
MAX_SHARED_UNCATEGORIZED = 10
MAX_SHARED_LABELS_PER_GROUP = 3
MAX_SHARED_LABELS = 15
MAX_SHARED_RULES = 10

SEPARATOR = "---------------"

# Labels without any merchant: an expression matching one of them matches any label, e.g. `.+`
ANY_LABELS = ["", "0", "CB 0000 FACT 010101"]


class CategorizeError(Exception):
    pass


# ---------------------------------------------------------------------------------------------
# Rules and their changes
# ---------------------------------------------------------------------------------------------


class Rule:
    """An auto-complete rule: the first rule whose regular expression matches the label of a
    transaction, from its start, gives its type and category."""

    def __init__(self, expr: str, tx_type: str, cat: str, desc: str = ""):
        self.expr = expr
        self.type = tx_type
        self.cat = cat
        self.desc = desc
        self.regex = re.compile(expr)

    @staticmethod
    def of(completion: TxCompletion) -> "Rule":
        return Rule(
            completion.regex.pattern,
            completion.tx_type,
            f"{completion.main_category}/{completion.sub_category}",
            completion.desc,
        )

    @property
    def outcome(self) -> Outcome:
        main, sub = self.cat.split("/")[:2]
        return self.type, main, sub

    def match(self, label: str) -> bool:
        return self.regex.match(label) is not None


def first_match(rules: List[Rule], label: str, start: int = 0) -> Optional[int]:
    """Return the index of the first rule matching the label, from the given index."""
    for i in range(start, len(rules)):
        if rules[i].match(label):
            return i
    return None


def description(reason: str, width: int = TEXT_WIDTH) -> str:
    """Return the description of a rule, from the reason of its change: printable text, wrapped
    into lines, keeping the paragraphs."""
    text = re.sub(r"[^\S\n]", " ", reason)
    text = "".join(c for c in text if c == "\n" or c.isprintable())
    paragraphs = [p for p in re.split(r"\n\s*\n", text.strip()) if p.strip()]
    return "\n\n".join(
        textwrap.fill(p, width, break_long_words=False, break_on_hyphens=False)
        for p in paragraphs
    )


@dataclass
class RuleChange:
    """A change of the rules, proposed by the agent: a new rule ("add"), or a new expression for an
    existing rule ("update"), and possibly a new description.
    """

    action: str
    expr: str
    # The reason of the change: the description of a new rule without `desc`
    reason: str = ""
    # Number of the rule, starting from 1: of the updated rule, or of the new rule once checked
    rule: Optional[int] = None
    type: Optional[str] = None
    cat: Optional[str] = None
    # Description of the new rule, or new description of the updated rule, empty to keep it
    new_desc: str = ""
    # Expression and description of the updated rule before the change
    old_expr: str = ""
    old_desc: str = ""
    # Why the change is rejected, empty if it is accepted
    error: str = ""
    # Number of uncategorized transactions that the change categorizes
    categorized: int = 0

    @staticmethod
    def load(raw: Dict) -> "RuleChange":
        return RuleChange(
            action=str(raw.get("action", "")),
            expr=str(raw.get("expr", "")),
            reason=str(raw.get("reason", "")),
            rule=raw.get("rule"),
            type=raw.get("type"),
            cat=raw.get("cat"),
            new_desc=str(raw.get("desc") or ""),
        )

    @property
    def desc(self) -> str:
        """The description of the rule: of a new rule, its reason by default, or the new
        description of an updated rule, empty to keep its description."""
        if self.action == "add":
            return description(self.new_desc or self.reason)
        return description(self.new_desc) if self.action == "update" else ""

    def summary(self) -> str:
        if self.action == "update":
            return f"update rule {self.rule}, '{self.expr}'"
        if self.action == "add":
            return f"add rule '{self.expr}' ({self.type}, {self.cat})"
        return f"{self.action} '{self.expr}'"


def check_outcome(
    tx_type: Optional[str], cat: Optional[str], categories: Set[str]
) -> str:
    """Check the type and the category given to transactions.

    :return: why they are invalid, empty if they are valid
    """
    if tx_type not in TxType.values():
        return f"unknown type: {tx_type!r}"
    if not isinstance(cat, str) or cat.count("/") != 1:
        return f"invalid category: {cat!r}, expected format: main/sub"
    if cat == "/":
        if tx_type == TxType.EXPENSE.value:
            return "an expense requires a category"
    elif cat not in categories:
        return f"unknown category: {cat!r}"
    return ""


@dataclass
class Categorization:
    """The categorization of an uncategorized transaction, proposed by the agent: its type and its
    category, and the rule persisting them for the next transactions of the merchant, if any. The
    action "none" means no proposal."""

    action: str
    type: Optional[str] = None
    cat: Optional[str] = None
    reason: str = ""
    # The categories that the transaction could have, the most likely first
    candidates: List[str] = field(default_factory=list)
    rule: Optional[RuleChange] = None
    # Why the categorization is rejected, empty if it is accepted
    error: str = ""
    # The category of the bank, if the category is its default one, given without the agent
    bank_category: str = ""

    @staticmethod
    def load(raw: Dict) -> "Categorization":
        candidates = raw.get("candidates")
        categorization = Categorization(
            action=str(raw.get("action", "")),
            type=raw.get("type"),
            cat=raw.get("cat"),
            reason=str(raw.get("reason", "")),
            candidates=(
                [c for c in candidates if isinstance(c, str)]
                if isinstance(candidates, list)
                else []
            ),
        )
        if isinstance(raw.get("rule"), dict):
            categorization.rule = categorization.rule_change(raw["rule"])
        return categorization

    def rule_change(self, raw: Dict) -> RuleChange:
        """Load a rule proposed for this categorization: a new rule gets its type and category,
        and its reason as default description."""
        return RuleChange.load(
            dict(raw, type=self.type, cat=self.cat, reason=self.reason)
        )

    @property
    def outcome(self) -> Outcome:
        main, sub = str(self.cat).split("/")[:2]
        return str(self.type), main, sub

    def summary(self) -> str:
        return f"{self.type}, {self.cat}"


class RuleChecker:
    """Check the rule changes against the transactions, and keep the rules with the applied
    changes.

    A change is rejected when it changes the outcome of a label: the outcome of the rule matching
    it, even for an uncategorized transaction, or for a label that no rule matches, the category
    given by hand. It is also rejected when it categorizes no uncategorized transaction.
    """

    def __init__(
        self,
        rules: List[Rule],
        categories: Iterable[str],
        history: Dict[str, Set[Outcome]],
        uncategorized: Dict[str, int],
    ):
        """
        :param rules: the current rules
        :param categories: the valid categories, as "main/sub"
        :param history: the outcomes of the categorized transactions, by label
        :param uncategorized: the number of uncategorized transactions, by label
        """
        self.rules = list(rules)
        self.categories = set(categories)
        self.history = {label: set(o) for label, o in history.items()}
        self.uncategorized = dict(uncategorized)
        self.labels = sorted(set(history) | set(uncategorized))
        self.first = {label: first_match(self.rules, label) for label in self.labels}

    def check_fields(self, change: RuleChange) -> str:
        try:
            regex = re.compile(change.expr)
        except re.error as e:
            return f"invalid regular expression: {e}"
        if not change.expr or any(regex.match(label) for label in ANY_LABELS):
            return "the expression matches any label"

        if change.action == "update":
            if not isinstance(change.rule, int) or not 1 <= change.rule <= len(
                self.rules
            ):
                return f"unknown rule: {change.rule}"
            if self.rules[change.rule - 1].expr == change.expr:
                return "the expression is unchanged"
            return ""

        if change.action == "add":
            return check_outcome(change.type, change.cat, self.categories)

        return f"unknown action: {change.action!r}"

    def evaluate(
        self, change: RuleChange
    ) -> Optional[Tuple[List[Rule], Dict[str, Optional[int]], List[str]]]:
        """Evaluate a change, without applying it. Set its error if it is rejected. Otherwise, set
        its rule number and its number of categorized transactions, and return the rules with the
        change, the first rule matching each label, and the uncategorized labels categorized.
        """
        change.error = self.check_fields(change)
        if change.error:
            return None

        if change.action == "add":
            new = Rule(change.expr, change.type, change.cat, change.desc)
            i = len(self.rules)
            rules = self.rules + [new]
        else:
            i = change.rule - 1
            old = self.rules[i]
            change.old_expr, change.type, change.cat = old.expr, old.type, old.cat
            change.old_desc = old.desc
            if change.desc.split() == old.desc.split():
                change.new_desc = ""  # the same description, maybe wrapped differently
            new = Rule(change.expr, old.type, old.cat, change.desc or old.desc)
            rules = list(self.rules)
            rules[i] = new

        first = dict(self.first)
        for label in self.labels:
            f = self.first[label]
            if f is not None and f < i:
                continue  # matched by a previous rule: not affected
            if new.match(label):
                first[label] = i
            elif f == i:
                first[label] = first_match(rules, label, i + 1)
        changed = [label for label in self.labels if first[label] != self.first[label]]

        broken = []
        for label in changed:
            old_i, new_i = self.first[label], first[label]
            if old_i is None and label not in self.history:
                continue  # an uncategorized label that the change categorizes
            new_outcome = None if new_i is None else rules[new_i].outcome
            expected = (
                self.history[label] if old_i is None else {self.rules[old_i].outcome}
            )
            if expected != {new_outcome}:
                broken.append(label)
        if broken:
            change.error = (
                f"it changes the category of {len(broken)} categorized label(s),"
                f" e.g. {broken[0]!r}"
            )
            return None

        categorized = [
            label
            for label in changed
            if label in self.uncategorized and self.first[label] is None
        ]
        change.categorized = sum(self.uncategorized[label] for label in categorized)
        if change.categorized == 0:
            change.error = "it categorizes no uncategorized transaction"
            return None

        change.rule = i + 1
        return rules, first, categorized

    def check(self, change: RuleChange) -> List[str]:
        """Check a change, without applying it: set its error if it is rejected.

        :return: the uncategorized labels that the change categorizes, if it is accepted
        """
        result = self.evaluate(change)
        return [] if result is None else result[2]

    def categorize(self, label: str, outcome: Outcome) -> None:
        """Categorize the transactions of an uncategorized label by hand, without rule: the next
        changes must keep their category."""
        self.history.setdefault(label, set()).add(outcome)
        self.uncategorized.pop(label, None)

    def apply(self, change: RuleChange) -> List[str]:
        """Apply an accepted change to the rules. The labels that it categorizes are then checked
        like the other categorized labels.

        :return: the uncategorized labels that the change categorizes
        """
        result = self.evaluate(change)
        if result is None:
            raise CategorizeError(f"cannot apply a rejected change: {change.error}")
        self.rules, self.first, labels = result
        outcome = self.rules[change.rule - 1].outcome
        for label in labels:
            self.history.setdefault(label, set()).add(outcome)
            del self.uncategorized[label]
        return labels


# ---------------------------------------------------------------------------------------------
# Transactions
# ---------------------------------------------------------------------------------------------


def month_files(cfg: Configuration, months: Optional[Set[str]] = None) -> List[Path]:
    """Return the monthly transaction files, e.g. "2024-11/2024-11.my-account.csv"."""
    files = sorted(cfg.root_dir.glob("20[1-9]*/*.csv"))
    return [f for f in files if months is None or f.parent.name in months]


def read_month_files(paths: List[Path]) -> DataFrame:
    columns = [
        "Account",
        "Month",
        "Date",
        "Label",
        "Amount",
        "Type",
        "MainCategory",
        "SubCategory",
    ]
    dfs = []
    for path in paths:
        df = pd.read_csv(path, dtype=str, keep_default_na=False)
        df["Account"] = path.name.split(".")[1]
        df["Month"] = path.parent.name
        dfs.append(df.reindex(columns=columns, fill_value=""))
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame(columns=columns)


def is_uncategorized(tx: DataFrame) -> pd.Series:
    return (tx["MainCategory"] == UNKNOWN_CATEGORY) & (
        tx["SubCategory"] == UNKNOWN_CATEGORY
    )


def in_months(tx: DataFrame, months: Optional[Set[str]]) -> pd.Series:
    return tx["Month"].isin(months) if months is not None else pd.Series(True, tx.index)


def period(months: Iterable[str]) -> str:
    months = sorted(months)
    return months[0] if len(months) == 1 else f"{months[0]} to {months[-1]}"


def categorize_command(months: Iterable[str]) -> str:
    """Return the command categorizing the transactions of the given months."""
    months = sorted(set(months))
    return "finance-toolkit categorize" + (
        f" --month {months[0]}" if len(months) == 1 else ""
    )


@dataclass
class BankDetails:
    """The details of a transaction given by its bank in the downloaded file."""

    # The text columns other than the ones of the monthly files, e.g. "Categorie: Alimentation"
    text: str = ""
    # The company of the bank, e.g. "Caisse d'Epargne"
    company: str = ""
    # The categories of the bank, the most specific first, e.g. the sub-category, then the
    # category
    categories: List[str] = field(default_factory=list)


def download_details(
    cfg: Configuration,
) -> Dict[Tuple[str, str, str, float], BankDetails]:
    """Return the details of the transactions given by the banks in the downloaded files, e.g. the
    category of the bank, by account, date, label and amount."""
    details = {}
    factory = PipelineFactory(cfg)
    paths = (
        [p for p in cfg.download_dir.iterdir() if p.is_file()]
        if cfg.download_dir.is_dir()
        else []
    )
    for path in paths:
        for account in cfg.accounts:
            if not account.match(path):
                continue
            try:
                pipeline = factory.new_transaction_pipeline(account)
                tx = pipeline.read_new_transactions(path)
            except Exception as e:  # the details are optional
                logging.debug(f"Cannot read the details of {path}: {e}")
                continue
            if tx is None:
                continue
            columns = [
                c
                for c in tx.columns
                if c not in STANDARD_COLUMNS and tx[c].dtype == object
            ]
            for _, row in tx.iterrows():
                values = {
                    c: row[c].strip()
                    for c in columns
                    if isinstance(row[c], str) and row[c].strip()
                }
                text = "; ".join(f"{c}: {v}" for c, v in values.items())
                categories = [
                    values[c] for c in pipeline.BANK_CATEGORY_COLUMNS if c in values
                ]
                if text:
                    date = pd.Timestamp(row["Date"]).strftime("%Y-%m-%d")
                    key = (
                        account.id,
                        date,
                        row["Label"],
                        round(float(row["Amount"]), 2),
                    )
                    details.setdefault(
                        key, BankDetails(text, pipeline.COMPANY, categories)
                    )
    return details


def to_amount(value: str) -> Optional[float]:
    try:
        return round(float(value), 2)
    except ValueError:
        return None


# ---------------------------------------------------------------------------------------------
# Agent
# ---------------------------------------------------------------------------------------------

PROMPT = """\
You help categorize the transactions of Finance Toolkit, a personal finance tool. Categorize the \
uncategorized transaction given at the end: give its type and its category. If its merchant is \
clearly identified, and its transactions are likely to recur, also propose an auto-complete rule \
giving them this type and this category, so that the next ones are categorized automatically. \
Work only with the files of the current directory, and do not ask questions.

How the rules work: the expression (`Expr`) of a rule is a Python regular expression, matched \
against the label of a transaction with `re.match`: from the start of the label, and case \
sensitive unless the expression starts with `(?i)`. The first matching rule, in the order of their \
number (`Rule`), gives the type (`Type`) and the category (`Category`, as `main/sub`) of the \
transaction.

Files, containing only the data similar to the transaction: the other transactions and rules \
are personal data, not shared.
- `uncategorized.csv`: the transaction to categorize, and the similar uncategorized transactions, \
that no rule matches, with the details given by the bank in the downloaded file, if any \
(`Details`), such as a simplified label or the category of the bank.
- `history.csv`: the categorized labels most similar to the transaction, a few per rule or \
category, with their type, their category, their number of transactions, and the number of the \
rule categorizing them (`Rule`, empty when categorized by hand).
- `rules.csv`: the rules similar to the transaction, with their number and their description, \
if any.
- `categories.csv`: the valid categories, with their description (`Description`), if any: \
what each category contains.

Find the category from:
1. The labels of `history.csv` and the rules of `rules.csv` of the same merchant: a merchant \
keeps its category, even when another bank or card spells or truncates its name differently, \
such as "STREAMPL" or "Streamplus" instead of "STREAMPLUS".
2. The details given by the bank, to identify the merchant or confirm its category.
3. The descriptions of the categories, to choose the category of the merchant.

Use only the categories of `categories.csv`, and the types expense, income, transfer, tax and \
credit. A type other than expense can have no category: `/`. In `reason`, explain the category in \
one to three sentences, quoting the evidence, e.g. a label of `history.csv`.

The rule (`rule`) is optional:
- Propose one only for a clearly identified merchant or a recurring pattern, e.g. a shop, a \
subscription or an employer: not for a one-off transaction, a transfer between people, a cash \
withdrawal, or a label made of references only.
- When an existing rule of the merchant, with the same type and category, misses the label, e.g. \
because another bank or card spells or truncates the name differently, update its expression \
(action "update") to match the label too, e.g. with an alternation or `(?i)`. Otherwise, add a \
rule (action "add"): it gets the type and the category of the transaction.
- The expression must match the transaction. An updated expression must still match all the \
labels that the rule matches now. The rule is checked against all the transactions, shared or \
not: a rule altering the category of a categorized transaction is rejected.
- Keep the expressions specific to a merchant, like the existing ones, e.g. `.*VIDEOCLUB.*`: never \
match only generic words such as "CB", "CARTE", "PRLV", "SEPA", "VIR", "FACT", a city, a date or \
a reference.
- In `desc`, the description of a new rule: describe the merchant, and why it has this category. \
For an update, the new description of the rule if the change makes the current one (`rules.csv`) \
incomplete, e.g. to mention another spelling of the merchant: merge the new information into it, \
instead of appending a sentence. Omit `desc` to keep the description.

The user reviews the categorization, then the rule. If the transaction cannot be categorized with \
confidence, return the action "none", with the reason. In `candidates`, give the categories that \
the transaction could have, if any, the most likely first: the user can then choose the category, \
or give more information about the transaction.
"""

CHOSEN_CATEGORY = """\
Categorize the transaction with this category, as the user decided. If you propose a rule, its \
description must explain the decision of the user: merge the explanation of the user, rephrased, \
with what you know of the merchant, and for an update with the current description of the rule, \
into one text, instead of appending the explanation.\
"""

RULE_TASK = """\
Propose the rule again, changed accordingly: with the action "add" or "update", the expression, \
and the description (`desc`), following the constraints above. Return the action "none" if no \
rule fits, with the reason.\
"""

# The fields of a rule proposed by the agent
RULE_PROPERTIES = {
    "action": {"type": "string", "enum": ["add", "update"]},
    "rule": {
        "type": "integer",
        "description": "For 'update' only: the number of the rule (Rule).",
    },
    "expr": {
        "type": "string",
        "description": "The regular expression, the new one for 'update'.",
    },
    "desc": {
        "type": "string",
        "description": "The description of a new rule, or the new description of an updated"
        " rule, if it changes.",
    },
}

# The categorization of a transaction, with the rule persisting it, if any
SCHEMA = {
    "type": "object",
    "properties": {
        "action": {"type": "string", "enum": ["categorize", "none"]},
        "type": {
            "type": "string",
            "enum": sorted(TxType.values()),
            "description": "For 'categorize': the type of the transaction.",
        },
        "cat": {
            "type": "string",
            "description": "For 'categorize': a category of categories.csv, or '/'.",
        },
        "reason": {"type": "string"},
        "candidates": {
            "type": "array",
            "items": {"type": "string"},
            "description": "The categories of categories.csv that the transaction could have,"
            " the most likely first.",
        },
        "rule": {
            "type": "object",
            "properties": RULE_PROPERTIES,
            "required": ["action", "expr"],
            "additionalProperties": False,
            "description": "For 'categorize', optional: the auto-complete rule giving this type"
            " and this category to the transaction, and to the next ones of the merchant.",
        },
    },
    "required": ["action", "reason"],
    "additionalProperties": False,
}

# A rule changed at the request of the user
RULE_SCHEMA = {
    "type": "object",
    "properties": dict(
        RULE_PROPERTIES,
        action={"type": "string", "enum": ["add", "update", "none"]},
        reason={"type": "string"},
    ),
    "required": ["action", "reason"],
    "additionalProperties": False,
}


@dataclass
class Feedback:
    """What the user tells the agent about a transaction, after a categorization that the user
    does not accept, or an answer without valid categorization."""

    # The previous answer of the agent
    previous: str = ""
    # More information about the transaction
    information: List[str] = field(default_factory=list)
    # The category chosen by the user, and why
    category: Optional[str] = None
    explanation: str = ""

    def prompt(self) -> str:
        lines = [self.previous]
        lines += [
            f'The user gives more information about the transaction: "{info}"'
            for info in self.information
        ]
        if self.category is None:
            lines.append(
                "Categorize the transaction with this information, or return none."
            )
        else:
            because = f', because: "{self.explanation}"' if self.explanation else "."
            lines += [
                f"The user chooses the category {self.category}{because}",
                CHOSEN_CATEGORY,
            ]
        return "\n" + "\n".join(lines) + "\n"


def task(tx_id: int) -> str:
    return (
        PROMPT
        + f"\nThe transaction to categorize: Id {tx_id} of `uncategorized.csv`.\n"
    )


def prompt(
    tx_id: int,
    feedback: Optional[Feedback] = None,
    rejected: Optional[Categorization] = None,
) -> str:
    """Return the prompt asking the categorization of the uncategorized transaction of the given
    id.

    :param feedback: what the user said about the transaction, if any
    :param rejected: the previous categorization, if it is rejected
    """
    text = task(tx_id)
    if feedback is not None:
        text += feedback.prompt()
    if rejected is not None:
        text += (
            f"\nYour previous categorization is rejected: {rejected.summary()}:"
            f" {rejected.error}. Propose another categorization, or none.\n"
        )
    return text


def rule_prompt(
    tx_id: int, categorization: Categorization, rule: RuleChange, request: str
) -> str:
    """Return the prompt asking to change the rule proposed for a categorized transaction.

    :param request: what to change, e.g. the instruction of the user
    """
    desc = f', with the description: "{rule.desc}"' if rule.desc else ""
    return task(tx_id) + (
        f"\nThe transaction is categorized: {categorization.summary()}. Your rule:"
        f" {rule.summary()}{desc}.\n{request}\n{RULE_TASK}\n"
    )


def words(text: str) -> Set[str]:
    """Return the words of a label or an expression, to compare them: in upper case, without
    accents, short words, and words containing digits, such as dates and references."""
    text = (
        unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode().upper()
    )
    return {
        w
        for w in re.findall(r"[A-Z0-9]+", text)
        if len(w) >= 3 and not any(c.isdigit() for c in w)
    }


def similar_words(a: str, b: str) -> bool:
    """Whether two words are the same, one being possibly truncated, e.g. "YOUTU" and "YOUTUBE"."""
    return a == b or (
        min(len(a), len(b)) >= MIN_TRUNCATED and (a.startswith(b) or b.startswith(a))
    )


class Similarity:
    """Find the labels similar to a label: sharing a word, other than a generic one."""

    def __init__(self, labels: Iterable[str]):
        labels = set(labels)
        self.total = len(labels)
        index: Dict[str, Set[str]] = {}
        for label in labels:
            for word in words(label) - GENERIC_WORDS:
                index.setdefault(word, set()).add(label)
        limit = max(GENERIC_MIN_LABELS, GENERIC_SHARE * self.total)
        self.generic = GENERIC_WORDS | {
            w for w, found in index.items() if len(found) > limit
        }
        # The labels, by word
        self.index = {w: found for w, found in index.items() if w not in self.generic}

    def keywords(self, text: str) -> Set[str]:
        return words(text) - self.generic

    def scores(self, label: str) -> Dict[str, float]:
        """Return the labels similar to a label, with their score: the more words they share, and
        the rarer these words, the higher."""
        scores: Dict[str, float] = {}
        for keyword in self.keywords(label):
            found: Set[str] = set()
            for word, labels in self.index.items():
                if similar_words(keyword, word):
                    found |= labels
            if not found:
                continue
            weight = math.log(1 + self.total / len(found))
            for other in found:
                scores[other] = scores.get(other, 0.0) + weight
        return scores


@dataclass
class SharedData:
    """The data shared with the agent for an uncategorized transaction."""

    uncategorized: DataFrame
    history: DataFrame
    rules: DataFrame

    def summary(self) -> str:
        return (
            f"{len(self.uncategorized)} uncategorized transaction(s),"
            f" {len(self.history)} categorized label(s), {len(self.rules)} rule(s)"
        )

    def write(self, directory: Path, categories: List[Category]) -> None:
        """Write the files read by the agent.

        :param categories: the valid categories, with their description
        """
        self.uncategorized.to_csv(directory / "uncategorized.csv", index=False)
        self.history.to_csv(directory / "history.csv", index=False)
        self.rules.to_csv(directory / "rules.csv", index=False)
        pd.DataFrame(
            [(c.name, c.desc) for c in categories], columns=["Category", "Description"]
        ).to_csv(directory / "categories.csv", index=False)


def share(
    row: pd.Series,
    uncategorized: DataFrame,
    tx: DataFrame,
    checker: RuleChecker,
    similarity: Similarity,
) -> SharedData:
    """Select the data shared with the agent for an uncategorized transaction: only the data
    similar to it, as the transactions are personal data. The accounts are not shared.

    :param row: the uncategorized transaction
    :param uncategorized: the uncategorized transactions, with their id and details
    :param tx: all the transactions
    """
    scores = similarity.scores(row["Label"])
    labels = list(scores)

    # The transaction, and the most similar uncategorized ones
    others = uncategorized[
        (uncategorized["Id"] != row["Id"]) & uncategorized["Label"].isin(labels)
    ]
    others = (
        others.assign(Score=others["Label"].map(scores))
        .sort_values("Score", ascending=False, kind="stable")
        .head(MAX_SHARED_UNCATEGORIZED)
    )
    shared_tx = uncategorized[
        (uncategorized["Id"] == row["Id"]) | uncategorized["Id"].isin(others["Id"])
    ][["Id", "Date", "Label", "Amount", "Details"]]

    # The most similar categorized labels, a few per rule, or per category if categorized by hand
    categorized = tx[~is_uncategorized(tx) & tx["Label"].isin(labels)]
    history = pd.DataFrame(
        {
            "Label": categorized["Label"],
            "Type": categorized["Type"],
            "Category": categorized["MainCategory"] + "/" + categorized["SubCategory"],
        }
    )
    history = (
        history.groupby(["Label", "Type", "Category"])
        .size()
        .reset_index(name="Transactions")
        if not history.empty
        else history.assign(Transactions=0)
    )
    history["Rule"] = [
        "" if checker.first.get(label) is None else checker.first[label] + 1
        for label in history["Label"]
    ]
    history["Score"] = history["Label"].map(scores)
    history["Group"] = [
        f"rule {r}" if r != "" else f"{t} {c}"
        for r, t, c in zip(history["Rule"], history["Type"], history["Category"])
    ]
    history = (
        history.sort_values(
            ["Score", "Transactions", "Label"],
            ascending=[False, False, True],
            kind="stable",
        )
        .groupby("Group", sort=False)
        .head(MAX_SHARED_LABELS_PER_GROUP)
        .head(MAX_SHARED_LABELS)
    )

    # The rules of these labels, and the rules whose expression has a similar word
    keywords = similarity.keywords(row["Label"])
    numbers = [int(r) for r in history["Rule"] if r != ""] + [
        i + 1
        for i, rule in enumerate(checker.rules)
        if any(similar_words(k, w) for k in keywords for w in words(rule.expr))
    ]
    numbers = sorted(list(dict.fromkeys(numbers))[:MAX_SHARED_RULES])
    rules = [checker.rules[n - 1] for n in numbers]

    return SharedData(
        uncategorized=shared_tx.reset_index(drop=True),
        history=history[["Label", "Type", "Category", "Transactions", "Rule"]],
        rules=pd.DataFrame(
            {
                "Rule": numbers,
                "Expr": [r.expr for r in rules],
                "Type": [r.type for r in rules],
                "Category": [r.cat for r in rules],
                "Description": [r.desc for r in rules],
            }
        ),
    )


def agent_available(command: str) -> bool:
    """Whether the executable of the agent is found."""
    return shutil.which(command) is not None


# ---------------------------------------------------------------------------------------------
# Configuration file
# ---------------------------------------------------------------------------------------------


def quote(value: str) -> str:
    """Quote a string for YAML, with single quotes: backslashes are kept as they are."""
    return "'" + value.replace("'", "''") + "'"


def scalar(value: str) -> str:
    return (
        value
        if re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_./-]*|/", value)
        else quote(value)
    )


def node_value(mapping: yaml.MappingNode, key: str) -> Optional[yaml.Node]:
    return next((v for k, v in mapping.value if k.value == key), None)


def literal_block(text: str, indent: str, comment: str = "") -> str:
    """Format a text as a literal block scalar, its lines indented: it can span several lines.

    :param comment: a comment, written after the indicator `|-`
    """
    return (
        "|-"
        + (f"  {comment}" if comment else "")
        + "".join("\n" + (indent + line if line else "") for line in text.split("\n"))
    )


def line_end(text: str, index: int) -> int:
    """Return the index of the end of the line containing the given index."""
    eol = text.find("\n", index)
    return len(text) if eol == -1 else eol


def trailing_comment(text: str, index: int) -> Tuple[str, int]:
    """Return the comment after the given index, on the same line, if any, and the end of the
    comment: the end of the line, or the index itself without comment."""
    eol = line_end(text, index)
    comment = text[index:eol].strip()
    return (comment, eol) if comment.startswith("#") else ("", index)


def end_of_content(text: str, node: yaml.Node) -> int:
    """Return the end of the content of a node, without the line breaks and the blank lines
    after a block scalar, which are part of it."""
    end = node.end_mark.index
    return len(text[:end].rstrip())


Edit = Tuple[int, int, str]


def update_edits(text: str, rules: yaml.Node, change: RuleChange) -> List[Edit]:
    """Return the edits of the configuration file updating a rule: its expression, and its
    description if it changes. A rule in flow style `{ ... }` is then rewritten in block style.
    """
    item = rules.value[change.rule - 1]
    expr = node_value(item, "expr")
    expr_edit = (expr.start_mark.index, expr.end_mark.index, quote(change.expr))
    if not change.desc:
        return [expr_edit]
    if rules.flow_style:
        raise CategorizeError("unsupported format of the rules: [ ... ]")

    if item.flow_style:
        indent = " " * item.start_mark.column
        fields = []
        for k, v in item.value:
            if k.value != "desc":
                start, end = v.start_mark.index, v.end_mark.index
                value = quote(change.expr) if k.value == "expr" else text[start:end]
                fields.append(f"{k.value}: {value}")
        fields.append("desc: " + literal_block(change.desc, indent + "  "))
        # A comment after the rule goes to its first line, out of the description
        comment, end = trailing_comment(text, item.end_mark.index)
        if comment:
            fields[0] += f"  {comment}"
        return [(item.start_mark.index, end, ("\n" + indent).join(fields))]

    indent = " " * item.value[0][0].start_mark.column
    desc = node_value(item, "desc")
    if desc is not None:
        end, comment = end_of_content(text, desc), ""
        if desc.style not in ("|", ">"):
            # A comment after a description on one line goes out of the new description
            comment, end = trailing_comment(text, end)
        block = literal_block(change.desc, indent + "  ", comment)
        return [expr_edit, (desc.start_mark.index, end, block)]
    eol = line_end(text, max(end_of_content(text, v) for _, v in item.value))
    block = literal_block(change.desc, indent + "  ")
    return [expr_edit, (eol, eol, f"\n{indent}desc: {block}")]


def add_edits(
    text: str, key: yaml.Node, rules: yaml.Node, change: RuleChange
) -> List[Edit]:
    """Return the edits of the configuration file appending a new rule, in the style of the last
    rule. In a section without rules, e.g. `auto-complete:` or `auto-complete: []`, the rule is
    written in block style, instead of the empty value.
    """
    edits: List[Edit] = []
    if isinstance(rules, yaml.SequenceNode) and rules.value:
        last = rules.value[-1]
        start = last.start_mark.index
        line_start = text.rfind("\n", 0, start) + 1
        prefix = text[line_start:start]
        flow = last.flow_style
        spaced = text.startswith("{ ", start)
        keys = [k.value for k, _ in last.value]
        end = (
            last.end_mark.index
            if flow
            else max(v.end_mark.index for _, v in last.value)
        )
    elif isinstance(rules, yaml.SequenceNode) or rules.tag == "tag:yaml.org,2002:null":
        prefix, flow, spaced, keys, end = "  - ", False, False, [], key.end_mark.index
        # The empty value, e.g. `[]` or `null`, if any, with the spaces before it
        value_start, value_end = rules.start_mark.index, rules.end_mark.index
        if value_start < value_end:
            edits.append((len(text[:value_start].rstrip(" ")), value_end, ""))
    else:
        raise CategorizeError("unsupported format of the rules: expected a list")
    if prefix.strip() != "-":
        raise CategorizeError(f"unsupported format of the rules: {prefix!r}")

    indent = " " * len(prefix)
    values = {
        "expr": quote(change.expr),
        "type": change.type,
        "cat": scalar(change.cat),
    }
    order = [k for k in keys if k in values] + [k for k in values if k not in keys]
    fields = [f"{k}: {values[k]}" for k in order]
    if flow and not change.desc:
        item = ", ".join(fields)
        line = prefix + ("{ " + item + " }" if spaced else "{" + item + "}")
    else:
        if change.desc:
            fields.append("desc: " + literal_block(change.desc, indent + "  "))
        line = prefix + ("\n" + indent).join(fields)
    # The end mark of a block scalar is after its line breaks, and blank lines
    eol = line_end(text, len(text[:end].rstrip()))
    edits.append((eol, eol, "\n" + line))
    return edits


def update_rules_text(text: str, changes: List[RuleChange]) -> str:
    """Apply the accepted changes to the YAML content of the configuration file, keeping its
    formatting and comments: an updated rule gets a new expression, and possibly a new
    description, and the new rules are appended in the style of the last rule.

    A rule with a description is written in block style, the description being a literal block
    scalar: it can span several lines.

    The changes are applied one after the other, as they are checked: a change can update a rule
    added or updated by a previous one.
    """
    for change in changes:
        root = yaml.compose(text)
        entry = next((kv for kv in root.value if kv[0].value == "auto-complete"), None)
        if entry is None:
            raise CategorizeError(
                "no section 'auto-complete' in the configuration file"
            )
        key, rules = entry
        edits = (
            update_edits(text, rules, change)
            if change.action == "update"
            else add_edits(text, key, rules, change)
        )
        for start, end, replacement in sorted(edits, reverse=True):
            text = text[:start] + replacement + text[end:]
    return text


def write_rules(path: Path, changes: List[RuleChange]) -> None:
    """Write the accepted changes into the configuration file, after checking that the result
    contains exactly the expected rules and settings."""
    text = path.read_text()
    old = yaml.safe_load(text)
    expected = [dict(r) for r in old["auto-complete"] or []]
    for change in changes:
        if change.action == "update":
            expected[change.rule - 1]["expr"] = change.expr
            if change.desc:
                expected[change.rule - 1]["desc"] = change.desc
        else:
            rule = {"expr": change.expr, "type": change.type, "cat": change.cat}
            if change.desc:
                rule["desc"] = change.desc
            expected.append(rule)

    new_text = update_rules_text(text, changes)
    new = yaml.safe_load(new_text)
    same_settings = {k: v for k, v in old.items() if k != "auto-complete"} == {
        k: v for k, v in new.items() if k != "auto-complete"
    }
    if not same_settings or new["auto-complete"] != expected:
        raise CategorizeError(f"failed to write the rules into {path}, it is unchanged")
    path.write_text(new_text)


# ---------------------------------------------------------------------------------------------
# Monthly files
# ---------------------------------------------------------------------------------------------


def read_records(content: str) -> List[Tuple[List[str], str]]:
    """Read the records of a CSV content, with their text, line break included: a record spans
    several lines when a quoted field contains a line break."""
    text: List[str] = []

    def lines() -> Iterator[str]:
        for line in io.StringIO(content, newline=""):
            text.append(line)
            yield line

    records = []
    # The reader reads the lines of a record only, before returning it
    for row in csv.reader(lines()):
        records.append((row, "".join(text)))
        text.clear()
    return records


def format_record(row: List[str], line_break: str) -> str:
    """Format a CSV record, ending with the given line break, possibly empty."""
    out = io.StringIO()
    csv.writer(out, lineterminator=line_break).writerow(row)
    return out.getvalue()


def apply_rules(paths: List[Path], rules: List[Rule]) -> Dict[Path, int]:
    """Categorize the uncategorized transactions of the monthly files with the rules. The other
    transactions, and the formatting of the files, are kept as they are: only the records of the
    categorized transactions are written again.

    :return: the number of categorized transactions, by file
    """
    counts = {}
    for path in paths:
        with path.open(newline="") as f:
            content = f.read()
        records = read_records(content)
        if not records:
            continue
        header = records[0][0]
        try:
            label, tx_type, main, sub = (
                header.index(c)
                for c in ["Label", "Type", "MainCategory", "SubCategory"]
            )
        except ValueError:
            continue

        count = 0
        texts = [text for _, text in records]
        for n, (row, text) in enumerate(records[1:], start=1):
            if len(row) != len(header) or (row[main], row[sub]) != (
                UNKNOWN_CATEGORY,
                UNKNOWN_CATEGORY,
            ):
                continue
            i = first_match(rules, row[label])
            if i is not None:
                row[tx_type], row[main], row[sub] = rules[i].outcome
                line_break = re.search(r"[\r\n]*\Z", text).group()
                texts[n] = format_record(row, line_break)
                count += 1

        if count:
            counts[path] = count
            with path.open("w", newline="") as f:
                f.write("".join(texts))
    return counts


def add_counts(total: Dict[Path, int], counts: Dict[Path, int]) -> None:
    for path, count in counts.items():
        total[path] = total.get(path, 0) + count


# ---------------------------------------------------------------------------------------------
# User interface
# ---------------------------------------------------------------------------------------------


def interactive() -> bool:
    """Whether the user can answer questions: the standard input is a terminal."""
    return sys.stdin.isatty()


def choose(ask: Ask, question: str, answers: Dict[str, str], end: str) -> str:
    """Ask a question until the answer is a key of the given answers, and return its value.

    :param end: the value returned at the end of the input
    """
    while True:
        try:
            answer = ask(style.question(question)).strip().lower()
        except EOFError:
            print()
            return end
        if answer in answers:
            return answers[answer]


def read_text(ask: Ask, question: str) -> str:
    """Ask the user a text, and return it on one line: empty at the end of the input."""
    try:
        return " ".join(ask(style.question(question)).split())
    except EOFError:
        print()
        return ""


def format_category(number: int, category: Category) -> str:
    """Format a category that the user can choose, by its number, with its description."""
    indent = " " * 5
    lines = [f"  {style.hint(f'{number}.')} {style.key(category.name)}"]
    lines += [
        indent + style.value(line)
        for line in textwrap.wrap(
            " ".join(category.desc.split()),
            TEXT_WIDTH,
            break_long_words=False,
            break_on_hyphens=False,
        )
    ]
    return "\n".join(lines)


def format_rules(verb: str, numbers: List[int]) -> str:
    """Format the numbers of the rules added or updated, e.g. "Rules added: 2 (rules 4, 5)."."""
    if not numbers:
        return f"Rules {verb}: 0."
    noun = "rule" if len(numbers) == 1 else "rules"
    return f"Rules {verb}: {len(numbers)} ({noun} {', '.join(map(str, numbers))})."


def format_tx(row: pd.Series) -> str:
    return f"{row['Date']}  {row['Account']}  {row['Label']}  {row['Amount']}"


def format_field(name: str, value: str) -> str:
    """Format a field of a proposal, its value on one or several lines."""
    label = name + ":"
    padding = " " * max(13 - len(label), 0)
    indent = " " * (2 + len(label) + len(padding))
    first, *others = value.split("\n")
    lines = [f"  {style.key(label)}{padding}{style.value(first)}"]
    lines += [
        indent + style.value(line.rstrip()) if line.strip() else "" for line in others
    ]
    return "\n".join(lines)


def format_transactions(rows: DataFrame) -> List[str]:
    """Format the transactions categorized by a categorization or a rule."""
    lines = ["  " + style.key(f"Categorizes {len(rows)} transaction(s):")]
    lines += [
        "    " + style.value(format_tx(row))
        for _, row in rows.head(MAX_LISTED).iterrows()
    ]
    if len(rows) > MAX_LISTED:
        lines.append("    " + style.value(f"... and {len(rows) - MAX_LISTED} more."))
    return lines


def format_categorization(categorization: Categorization, rows: DataFrame) -> str:
    """Format a categorization, with the transactions that it categorizes: those of the label."""
    fields = [
        ("Type", categorization.type),
        ("Category", categorization.cat),
        ("Reason", description(categorization.reason)),
    ]
    title = (
        "Default categorization:" if categorization.bank_category else "Categorization:"
    )
    lines = [style.key(title)]
    lines += [format_field(name, value) for name, value in fields]
    return "\n".join(lines + format_transactions(rows))


def format_rule(change: RuleChange, rows: DataFrame) -> str:
    """Format a rule proposed for a categorization, with the transactions that it categorizes."""
    if change.action == "update":
        fields = [
            ("Action", f"update rule {change.rule}"),
            ("Expression", f"'{change.old_expr}' -> '{change.expr}'"),
        ]
    else:
        fields = [
            ("Action", f"add rule {change.rule}"),
            ("Expression", f"'{change.expr}'"),
        ]
    if change.desc:
        fields.append(("Description", change.desc))
        if change.action == "update" and change.old_desc:
            fields.append(("Replaces", change.old_desc))
    lines = [style.key("Rule, for the next transactions:")]
    lines += [format_field(name, value) for name, value in fields]
    return "\n".join(lines + format_transactions(rows))


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


class Review:
    """The review of the categorizations proposed by the agent, and of their rules, one
    uncategorized transaction at a time."""

    def __init__(
        self,
        cfg: Configuration,
        months: Optional[Set[str]],
        tx: DataFrame,
        agent,
        ask: Ask,
    ):
        """
        :param tx: all the transactions, with those of the months already categorized by the
            existing rules
        """
        self.cfg = cfg
        self.months = months
        self.tx = tx
        self.agent = agent
        self.ask = ask
        self.in_scope = in_months(tx, months)

        uncategorized = tx[self.in_scope & is_uncategorized(tx)]
        details = download_details(cfg) if not uncategorized.empty else {}
        queue = uncategorized.sort_values("Date", kind="stable").reset_index(drop=True)
        bank = [
            details.get((a, d, lb, to_amount(m)), BankDetails())
            for a, d, lb, m in queue[["Account", "Date", "Label", "Amount"]].itertuples(
                index=False
            )
        ]
        # The category of the bank having a default category, and this category
        defaults = [
            cfg.categorize_cfg.default_category(b.company, b.categories) or ("", "")
            for b in bank
        ]
        self.queue = queue.assign(
            Id=range(1, len(queue) + 1),
            Details=[b.text for b in bank],
            BankCategory=[bank_category for bank_category, _ in defaults],
            DefaultCategory=[cat for _, cat in defaults],
        )

        history: Dict[str, Set[Outcome]] = {}
        categorized = tx[~is_uncategorized(tx)]
        for row in categorized[
            ["Label", "Type", "MainCategory", "SubCategory"]
        ].itertuples(index=False):
            history.setdefault(row[0], set()).add(tuple(row[1:]))
        self.checker = RuleChecker(
            [Rule.of(c) for c in cfg.autocomplete],
            cfg.categories(),
            history,
            uncategorized["Label"].value_counts().to_dict(),
        )
        self.similarity = Similarity(tx["Label"])

        # Labels of the transactions skipped by the user, or without proposal
        self.skipped: Set[str] = set()
        self.counts: Dict[Path, int] = {}
        # Numbers of the rules added and updated
        self.added: List[int] = []
        self.updated: List[int] = []

    def uncategorized(self) -> DataFrame:
        return self.queue[self.queue["Label"].isin(list(self.checker.uncategorized))]

    def pending(self) -> DataFrame:
        """The uncategorized transactions not reviewed yet: none once the review is complete."""
        uncategorized = self.uncategorized()
        return uncategorized[~uncategorized["Label"].isin(list(self.skipped))]

    def run(self) -> None:
        try:
            while True:
                pending = self.pending()
                if pending.empty or not self.review(pending.iloc[0], len(pending)):
                    return
        except KeyboardInterrupt:
            print(style.system("\nInterrupted."))

    def report(self, finished: bool = True) -> None:
        """Print the statistics of the review, and how to continue it if it stopped before the
        end, e.g. when the user quits."""
        lines = [
            SEPARATOR,
            format_rules("added", self.added),
            format_rules("updated", sorted(set(self.updated))),
            f"Categorized {sum(self.counts.values())} transaction(s):",
        ]
        lines += [f"- {path}: {count}" for path, count in sorted(self.counts.items())]
        left = int((self.in_scope & is_uncategorized(self.tx)).sum())
        lines.append(f"Uncategorized transaction(s) left: {left}.")
        print(style.system("\n".join(lines)))
        pending = self.pending()
        if not pending.empty:
            print(
                style.system(
                    f"Not reviewed: {len(pending)} transaction(s). To continue, run:"
                )
                + f"\n\n    {style.hint(categorize_command(pending['Month']))}\n"
            )
        if self.counts:
            print(style.system("Run the command 'merge' to update total.csv."))
        if finished:
            print(style.system("Finished."))

    def same_label(self, row: pd.Series) -> DataFrame:
        """The uncategorized transactions of the label of a transaction, categorized together."""
        uncategorized = self.uncategorized()
        return uncategorized[uncategorized["Label"] == row["Label"]]

    def review(self, row: pd.Series, left: int) -> bool:
        """Review the categorization proposed for a transaction, then the rule persisting it.

        :return: whether to continue with the next transaction
        """
        print(style.system(SEPARATOR))
        print(style.key(f"Uncategorized transaction ({left} left):"))
        print("  " + style.value(format_tx(row)))
        if row["Details"]:
            print(f"  {style.key('Details:')} {style.value(row['Details'])}")

        feedback: Optional[Feedback] = None
        while True:
            proposal = self.propose(row, feedback)
            categorization = self.with_default(row, proposal, feedback)
            valid = categorization.action == "categorize" and not categorization.error
            if valid:
                print(format_categorization(categorization, self.same_label(row)))
                if feedback is not None and feedback.category == categorization.cat:
                    break  # the category chosen by the user
            feedback = feedback or Feedback()
            feedback.previous = previous_answer(proposal)
            answer = self.ask_feedback(feedback, categorization.candidates, valid)
            if answer == "y":
                break
            if answer == "q":
                print(style.system("Stopped."))
                return False
            if answer == "s":
                self.skipped.add(row["Label"])
                print(style.system("Skipped."))
                return True

        rule = self.review_rule(row, categorization)
        self.save(row, categorization, rule)
        return True

    def with_default(
        self, row: pd.Series, proposal: Categorization, feedback: Optional[Feedback]
    ) -> Categorization:
        """Return the categorization of a transaction: the one proposed by the agent, or without
        valid proposal, the default category of the category given by the bank, if any, see
        `categorize.bank-categories` in the configuration. No default replaces the category
        chosen by the user. The default categorization has no rule, as the agent found no
        merchant.

        :param proposal: the last answer of the agent
        """
        valid = proposal.action == "categorize" and not proposal.error
        chosen = feedback is not None and feedback.category is not None
        if valid or chosen or not row["DefaultCategory"]:
            return proposal
        cat = row["DefaultCategory"]
        bank_category = row["BankCategory"]
        return Categorization(
            action="categorize",
            type=(
                row["Type"] if row["Type"] in TxType.values() else TxType.EXPENSE.value
            ),
            cat=cat,
            reason=f"Default category of the bank's category {bank_category!r}, see"
            " categorize.bank-categories in finance-tools.yml.",
            candidates=[cat] + [c for c in proposal.candidates if c != cat],
            bank_category=bank_category,
        )

    def ask_feedback(
        self, feedback: Feedback, candidates: List[str], valid: bool
    ) -> str:
        """Ask the user what to do with the categorization of a transaction, and add the answer
        to the feedback for the agent.

        :param candidates: the categories that the transaction could have, according to the agent
        :param valid: whether there is a valid categorization, that the user can accept
        :return: "y" to accept the categorization, "c" for a category chosen, "i" for more
            information, "s" to skip, "q" to quit
        """
        answers = {
            "c": "c",
            "choose": "c",
            "i": "i",
            "info": "i",
            "s": "s",
            "skip": "s",
            "q": "q",
            "quit": "q",
        }
        if valid:
            question = (
                "Accept the category (y), choose another category (c), give more information"
                " (i), skip (s) or quit (q)? [Y/c/i/s/q]: "
            )
            answers.update({"y": "y", "yes": "y", "": "y"})
        else:
            question = (
                "Choose the category (c) yourself, give more information (i), skip (s)"
                " or quit (q)? [c/i/S/q]: "
            )
            answers[""] = "s"
        while True:
            answer = choose(self.ask, question, answers, end="q")
            if answer == "i":
                information = read_text(
                    self.ask,
                    "More information about the transaction (shared with Claude Code): ",
                )
                if information:
                    feedback.information.append(information)
                    return answer
            elif answer == "c":
                category = self.choose_category(candidates)
                if category is not None:
                    feedback.category = category
                    feedback.explanation = read_text(
                        self.ask,
                        "Why this category? (shared with Claude Code, for the description"
                        " of the rule): ",
                    )
                    return answer
            else:
                return answer

    def review_rule(
        self, row: pd.Series, categorization: Categorization
    ) -> Optional[RuleChange]:
        """Review the rule proposed with an accepted categorization, if any: the user saves it,
        updates it with an instruction for the agent, until satisfied, or categorizes the
        transaction without rule.

        :return: the rule to save, if any
        """
        rule = categorization.rule
        # Whether the rule is already changed by the agent after a rejection
        retried = False
        while rule is not None:
            labels = self.check_rule(row, categorization, rule)
            if rule.error:
                print(style.system(f"Rejected rule: {rule.summary()}: {rule.error}."))
                if retried:
                    print(style.system("No valid rule."))
                    return None
                retried = True
                request = f"It is rejected: {rule.error}."
                rule = self.change_rule(row, categorization, rule, request)
                continue
            retried = False
            print(format_rule(rule, self.queue[self.queue["Label"].isin(labels)]))
            answer = choose(
                self.ask,
                "Save the rule into the auto-complete (y), update it (u), or not (n)?"
                " [Y/u/n]: ",
                {
                    "y": "y",
                    "yes": "y",
                    "": "y",
                    "u": "u",
                    "update": "u",
                    "n": "n",
                    "no": "n",
                },
                end="n",
            )
            if answer == "y":
                return rule
            if answer == "n":
                return None
            instruction = read_text(
                self.ask, "How to update the rule? (shared with Claude Code): "
            )
            if instruction:
                request = f'The user asks to update it: "{instruction}"'
                rule = self.change_rule(row, categorization, rule, request)
        return None

    def check_rule(
        self, row: pd.Series, categorization: Categorization, rule: RuleChange
    ) -> List[str]:
        """Check a rule proposed for a categorization, without applying it: set its error if it
        is rejected. It must give the type and the category of the categorization to the
        transaction.

        :return: the uncategorized labels that the rule categorizes, if it is accepted
        """
        labels = self.checker.check(rule)
        if not rule.error and row["Label"] not in labels:
            rule.error = "it does not match the transaction"
        if not rule.error and (rule.type, rule.cat) != (
            categorization.type,
            categorization.cat,
        ):
            rule.error = f"it gives {rule.type}, {rule.cat}, instead of {categorization.summary()}"
        return [] if rule.error else labels

    def change_rule(
        self,
        row: pd.Series,
        categorization: Categorization,
        rule: RuleChange,
        request: str,
    ) -> Optional[RuleChange]:
        """Ask the agent to change the rule proposed for a categorization.

        :param request: what to change, e.g. the instruction of the user
        :return: the new rule, if any
        """
        output = self.run_agent(
            row,
            rule_prompt(row["Id"], categorization, rule, request),
            RULE_SCHEMA,
            "Asking Claude Code to update the rule...",
        )
        if output.get("action") == "none":
            print(style.key("No rule:"))
            print(format_field("Reason", description(str(output.get("reason", "")))))
            return None
        return categorization.rule_change(output)

    def check_categorization(
        self, categorization: Categorization, feedback: Optional[Feedback]
    ) -> str:
        """Check a categorization: its type and its category, the one chosen by the user if any.

        :return: why it is rejected, empty if it is accepted
        """
        error = check_outcome(
            categorization.type, categorization.cat, self.checker.categories
        )
        chosen = feedback.category if feedback is not None else None
        if not error and chosen is not None and categorization.cat != chosen:
            error = f"its category is not {chosen}, chosen by the user"
        return error

    def choose_category(self, candidates: List[str]) -> Optional[str]:
        """Ask the user to choose a category: one of the candidates by its number, or any
        category by its name.

        :param candidates: the categories that the transaction could have, according to the agent
        :return: the category, or None to go back
        """
        candidates = [
            c for c in dict.fromkeys(candidates) if c in self.checker.categories
        ][:MAX_CANDIDATES]
        if candidates:
            print(style.key("Categories proposed by Claude Code:"))
            for i, name in enumerate(candidates, start=1):
                print(format_category(i, self.cfg.category_dict[name]))
        numbers = f"1-{len(candidates)}, " if candidates else ""
        question = f"Category [{numbers}a name, ? to list them, Enter to go back]: "
        while True:
            try:
                answer = self.ask(style.question(question)).strip()
            except EOFError:
                print()
                return None
            if not answer:
                return None
            if answer == "?":
                print(
                    style.value(
                        textwrap.fill(
                            ", ".join(sorted(self.checker.categories)),
                            TEXT_WIDTH,
                            initial_indent="  ",
                            subsequent_indent="  ",
                            break_on_hyphens=False,
                        )
                    )
                )
            elif answer.isdigit() and 1 <= int(answer) <= len(candidates):
                return candidates[int(answer) - 1]
            elif answer in self.checker.categories:
                return answer
            else:
                print(style.system(f"Unknown category: {answer!r}."))

    def run_agent(self, row: pd.Series, text: str, schema: Dict, message: str) -> Dict:
        """Run the agent with the data shared for a transaction.

        :param message: the message printed, where `{shared}` is the summary of the shared data
        """
        shared = share(
            row, self.uncategorized(), self.tx, self.checker, self.similarity
        )
        with tempfile.TemporaryDirectory(prefix="finance-toolkit-") as d:
            shared.write(
                Path(d), [self.cfg.category_dict[c] for c in self.cfg.categories()]
            )
            print(style.system(message.format(shared=shared.summary())), flush=True)
            output = self.agent.run(text, schema, Path(d))
        logging.debug(f"Agent output: {json.dumps(output)}")
        return output

    def propose(
        self, row: pd.Series, feedback: Optional[Feedback] = None
    ) -> Categorization:
        """Ask the agent to categorize a transaction, and check the categorization.

        :param feedback: what the user said about the transaction, if any
        :return: the last answer of the agent: an accepted categorization, the action "none", or
            a rejected categorization, with its error
        """
        rejected = None
        for _ in range(ATTEMPTS):
            if rejected is not None:
                message = "Asking Claude Code for another categorization..."
            elif feedback is not None:
                message = (
                    "Asking Claude Code again, with your answer (shared: {shared})..."
                )
            else:
                message = "Asking Claude Code (shared: {shared})..."
            output = self.run_agent(
                row, prompt(row["Id"], feedback, rejected), SCHEMA, message
            )
            categorization = Categorization.load(output)
            if categorization.action == "none":
                print(style.key("No proposal:"))
                print(format_field("Reason", description(categorization.reason)))
                return categorization
            categorization.error = self.check_categorization(categorization, feedback)
            if not categorization.error:
                return categorization
            print(
                style.system(
                    f"Rejected categorization: {categorization.summary()}:"
                    f" {categorization.error}."
                )
            )
            rejected = categorization
        print(style.system("No valid categorization."))
        return rejected

    def save(
        self,
        row: pd.Series,
        categorization: Categorization,
        rule: Optional[RuleChange],
    ) -> None:
        """Categorize the transactions of the label in the monthly files: with the rule, if any,
        written into the configuration file, and then also the other transactions that the rule
        matches."""
        paths = month_files(self.cfg, self.months)
        if rule is not None:
            write_rules(self.cfg.cfg_path, [rule])
            labels = self.checker.apply(rule)
            counts = apply_rules(paths, self.checker.rules)
            if rule.action == "update":
                self.updated.append(rule.rule)
            else:
                self.added.append(rule.rule)
        else:
            label = row["Label"]
            exact = Rule(
                re.escape(label) + r"\Z", categorization.type, categorization.cat
            )
            counts = apply_rules(paths, [exact])
            self.checker.categorize(label, categorization.outcome)
            labels = [label]
        add_counts(self.counts, counts)

        mask = self.in_scope & is_uncategorized(self.tx) & self.tx["Label"].isin(labels)
        for column, value in zip(
            ["Type", "MainCategory", "SubCategory"], categorization.outcome
        ):
            self.tx.loc[mask, column] = value
        categorized = f"{sum(counts.values())} transaction(s) categorized"
        if rule is None:
            print(style.system(f"Saved: {categorized}, without rule."))
        else:
            verb = "updated" if rule.action == "update" else "added"
            print(style.system(f"Saved: rule {rule.rule} {verb}, {categorized}."))


def previous_answer(categorization: Categorization) -> str:
    """Tell the agent its previous answer, for the user's feedback."""
    if categorization.action == "none":
        return f"Your previous answer is no proposal, because: {categorization.reason}"
    if categorization.error:
        return (
            f"Your previous categorization is rejected: {categorization.summary()}:"
            f" {categorization.error}."
        )
    return (
        f"Your previous categorization: {categorization.summary()}, because:"
        f" {categorization.reason}"
    )


def categorize(
    cfg: Configuration,
    months: Optional[Set[str]] = None,
    agent=None,
    ask: Optional[Ask] = None,
) -> None:
    """Categorize the uncategorized transactions: for each of them, the agent proposes a type and
    a category, and possibly an auto-complete rule giving them to the next transactions of the
    merchant. The user reviews the categorization, then the rule. The transactions are categorized
    in the monthly files at once, and an accepted rule is written into the configuration file.

    :param cfg: the configuration
    :param months: the months of the transactions to categorize, e.g. {"2026-11"}, default: all
    :param agent: the coding agent, default: Claude Code
    :param ask: ask a question to the user, default: `input()`
    """
    print(style.system(f"$$$ Categorize $$$\n{SEPARATOR}"))
    tx = read_month_files(month_files(cfg))
    uncategorized = tx[in_months(tx, months) & is_uncategorized(tx)]
    if uncategorized.empty:
        print(style.system("No uncategorized transaction.\nFinished."))
        return
    print(
        style.system(
            f"{len(uncategorized)} uncategorized transaction(s)"
            f" ({period(uncategorized['Month'].unique())})."
        )
    )

    # The transactions that the existing rules match are categorized without the agent
    counts = apply_rules(
        month_files(cfg, months), [Rule.of(c) for c in cfg.autocomplete]
    )
    if counts:
        print(
            style.system(
                f"Categorized {sum(counts.values())} transaction(s) with the existing"
                " rules."
            )
        )
        tx = read_month_files(month_files(cfg))

    review = Review(
        cfg,
        months,
        tx,
        agent or ClaudeCode(cfg.categorize_cfg.command),
        ask or input,
    )
    add_counts(review.counts, counts)
    try:
        if not review.queue.empty:
            print(
                style.system(
                    "For each of the others, Claude Code proposes a category, and a rule for"
                    " the next transactions of the merchant, for you to review."
                )
            )
            review.run()
    except (AgentError, CategorizeError):
        # The accepted changes are saved: tell what they are, and how to continue
        review.report(finished=False)
        raise
    review.report()


def offer_to_categorize(cfg: Configuration, months: Set[str]) -> None:
    """After the command `move`: ask the user whether to categorize the uncategorized transactions
    of the months moved now, or later. Nothing is asked if Claude Code is not found.

    :param months: the months of the transactions moved
    """
    if not months or not agent_available(cfg.categorize_cfg.command):
        return
    tx = read_month_files(month_files(cfg, months))
    uncategorized = tx[is_uncategorized(tx)]
    if uncategorized.empty:
        return

    found = sorted(uncategorized["Month"].unique())
    command = categorize_command(found)
    print(style.system(SEPARATOR))
    print(
        style.system(
            f"{len(uncategorized)} uncategorized transaction(s) ({period(found)})."
        )
    )
    if not interactive():
        print(
            style.system("To categorize them with Claude Code, run: ")
            + style.hint(command)
        )
        return
    answer = choose(
        input,
        "Categorize them now with Claude Code, reviewing each one? [y/N]: ",
        {"y": "y", "yes": "y", "n": "n", "no": "n", "": "n"},
        end="n",
    )
    if answer == "y":
        categorize(cfg, set(found))
    else:
        print(
            style.system("Postponed. To categorize them later, run: ")
            + style.hint(command)
        )
