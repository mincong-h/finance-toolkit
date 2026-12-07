"""Categorize the uncategorized transactions by improving the auto-complete rules with a coding
agent, one transaction at a time, see docs/categorize.md.

1. Collect the uncategorized transactions (category "unknown/unknown") of the monthly files, and
   categorize those that the existing rules match.
2. For each other transaction, ask the agent to propose one change of the rules: a new expression
   for a rule, or a new rule. The agent gets the transactions already categorized, the rules, and
   the details given by the banks in the downloaded files.
3. Check the change against all the transactions, and reject it if it changes the category of a
   categorized transaction, or categorizes no uncategorized transaction. The agent can then
   propose another change.
4. Show the change, and the transactions that it categorizes, to the user, who accepts it or not.
   Without a valid proposal, the user can choose the category, or give more information about the
   transaction: the agent then proposes a change again.
5. Write an accepted change into the configuration file at once, keeping its formatting and
   comments, and categorize the transactions in the monthly files.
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
    existing rule ("update"), and possibly a new description. The action "none" means no proposal.
    """

    action: str
    expr: str
    reason: str = ""
    # Number of the rule, starting from 1: of the updated rule, or of the new rule once checked
    rule: Optional[int] = None
    type: Optional[str] = None
    cat: Optional[str] = None
    # New description of the updated rule, empty to keep its description
    new_desc: str = ""
    # For the action "none": the categories that the transaction could have, the most likely first
    candidates: List[str] = field(default_factory=list)
    # Expression and description of the updated rule before the change
    old_expr: str = ""
    old_desc: str = ""
    # Why the change is rejected, empty if it is accepted
    error: str = ""
    # Number of uncategorized transactions that the change categorizes
    categorized: int = 0

    @staticmethod
    def load(raw: Dict) -> "RuleChange":
        candidates = raw.get("candidates")
        return RuleChange(
            action=str(raw.get("action", "")),
            expr=str(raw.get("expr", "")),
            reason=str(raw.get("reason", "")),
            rule=raw.get("rule"),
            type=raw.get("type"),
            cat=raw.get("cat"),
            new_desc=str(raw.get("desc") or ""),
            candidates=(
                [c for c in candidates if isinstance(c, str)]
                if isinstance(candidates, list)
                else []
            ),
        )

    @property
    def desc(self) -> str:
        """The description of the rule: the reason of a new rule, or the new description of an
        updated rule, empty to keep its description."""
        if self.action == "add":
            return description(self.reason)
        return description(self.new_desc) if self.action == "update" else ""

    def summary(self) -> str:
        if self.action == "update":
            return f"update rule {self.rule}, '{self.expr}'"
        if self.action == "add":
            return f"add rule '{self.expr}' ({self.type}, {self.cat})"
        return f"{self.action} '{self.expr}'"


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
            if change.type not in TxType.values():
                return f"unknown type: {change.type!r}"
            if not isinstance(change.cat, str) or change.cat.count("/") != 1:
                return f"invalid category: {change.cat!r}, expected format: main/sub"
            if change.cat == "/":
                if change.type == TxType.EXPENSE.value:
                    return "an expense requires a category"
            elif change.cat not in self.categories:
                return f"unknown category: {change.cat!r}"
            return ""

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


def download_details(cfg: Configuration) -> Dict[Tuple[str, str, str, float], str]:
    """Return the details of the transactions given by the banks in the downloaded files, e.g. the
    category of the bank, by account, date, label and amount.

    The details are the text columns other than the ones of the monthly files.
    """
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
                tx = factory.new_transaction_pipeline(account).read_new_transactions(
                    path
                )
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
                text = "; ".join(
                    f"{c}: {row[c].strip()}"
                    for c in columns
                    if isinstance(row[c], str) and row[c].strip()
                )
                if text:
                    date = pd.Timestamp(row["Date"]).strftime("%Y-%m-%d")
                    key = (
                        account.id,
                        date,
                        row["Label"],
                        round(float(row["Amount"]), 2),
                    )
                    details.setdefault(key, text)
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
You help categorize the transactions of Finance Toolkit, a personal finance tool, by improving \
its auto-complete rules: propose one change of the rules categorizing the uncategorized \
transaction given at the end. Work only with the files of the current directory, and do not ask \
questions.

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

Find the change from:
1. An existing rule missing the label, e.g. because another bank or card spells or truncates \
the name of the merchant differently, such as "STREAMPL" or "Streamplus" instead of \
"STREAMPLUS": update its expression (action "update") to match the label too, e.g. with an \
alternation or `(?i)`.
2. Similar labels in `history.csv` categorized by hand, or other uncategorized transactions of the \
same merchant: add a rule (action "add") matching them too.
3. The details given by the bank, to identify the merchant or confirm its category.
4. The descriptions of the categories, to choose the category of the merchant.

Constraints:
- Use only the categories of `categories.csv`, and the types expense, income, transfer, tax and \
credit. A type other than expense can have no category: `/`.
- An updated expression must still match all the labels that the rule matches now, and no label \
categorized differently. The change is checked against all the transactions, shared or not: a \
change altering the category of a categorized transaction is rejected.
- Keep the expressions specific to a merchant, like the existing ones, e.g. `.*VIDEOCLUB.*`: never \
match only generic words such as "CB", "CARTE", "PRLV", "SEPA", "VIR", "FACT", a city, a date or \
a reference.
- Prefer updating the rule of a merchant to adding another rule for it.
- Leave uncategorized the transactions without a clear merchant or category, e.g. transfers \
between people, cash withdrawals, or labels made of references only.

The change is checked against all the transactions, then reviewed by the user. In `reason`, \
explain it in one to three sentences, quoting the evidence, e.g. a label of `history.csv`. The \
reason of a new rule is saved as its description: describe the merchant, and why it has this \
category. For an update, give in `desc` the new description of the rule if the change makes the \
current one (`rules.csv`) incomplete, e.g. to mention another spelling of the merchant: merge the \
new information into it, instead of appending a sentence. Omit `desc` to keep the description.

If the transaction cannot be categorized with confidence, return the action "none", with the \
reason, and in `candidates` the categories that it could have, if any, the most likely first: \
the user can then choose the category, or give more information about the transaction.
"""

CHOSEN_CATEGORY = """\
Propose a change giving this category: update the rule of the merchant if it has this category, \
or add a rule. Its description must explain the decision of the user: merge the explanation of \
the user, rephrased, with what you know of the merchant, and for an update with the current \
description of the rule, into one text, instead of appending the explanation. For an update, give \
the description in `desc`. Return the action "none" only if no rule can match the transaction, \
e.g. when its label has no word specific to the merchant.\
"""

SCHEMA = {
    "type": "object",
    "properties": {
        "action": {"type": "string", "enum": ["add", "update", "none"]},
        "rule": {
            "type": "integer",
            "description": "For 'update' only: the number of the rule (Rule).",
        },
        "expr": {
            "type": "string",
            "description": "The regular expression, the new one for 'update'.",
        },
        "type": {
            "type": "string",
            "enum": sorted(TxType.values()),
            "description": "For 'add' only: the type of the transactions.",
        },
        "cat": {
            "type": "string",
            "description": "For 'add' only: a category of categories.csv, or '/'.",
        },
        "desc": {
            "type": "string",
            "description": "For 'update' only: the new description of the rule, if it changes.",
        },
        "candidates": {
            "type": "array",
            "items": {"type": "string"},
            "description": "For 'none' only: the categories of categories.csv that the"
            " transaction could have, the most likely first.",
        },
        "reason": {"type": "string"},
    },
    "required": ["action", "reason"],
    "additionalProperties": False,
}


@dataclass
class Feedback:
    """What the user tells the agent about a transaction, after an answer without valid proposal."""

    # The previous answer of the agent, without valid proposal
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
            lines.append("Propose a change with this information, or none.")
        else:
            because = f', because: "{self.explanation}"' if self.explanation else "."
            lines += [
                f"The user chooses the category {self.category}{because}",
                CHOSEN_CATEGORY,
            ]
        return "\n" + "\n".join(lines) + "\n"


def prompt(
    tx_id: int,
    feedback: Optional[Feedback] = None,
    rejected: Optional[RuleChange] = None,
) -> str:
    """Return the prompt asking a change for the uncategorized transaction of the given id.

    :param feedback: what the user said about the transaction, if any
    :param rejected: the previous proposal, if it is rejected
    """
    text = (
        PROMPT
        + f"\nThe transaction to categorize: Id {tx_id} of `uncategorized.csv`.\n"
    )
    if feedback is not None:
        text += feedback.prompt()
    if rejected is not None:
        text += (
            f"\nYour previous proposal is rejected: {rejected.summary()}: {rejected.error}."
            " Propose another change, or none.\n"
        )
    return text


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
            answer = ask(question).strip().lower()
        except EOFError:
            print()
            return end
        if answer in answers:
            return answers[answer]


def read_text(ask: Ask, question: str) -> str:
    """Ask the user a text, and return it on one line: empty at the end of the input."""
    try:
        return " ".join(ask(question).split())
    except EOFError:
        print()
        return ""


def format_category(number: int, category: Category) -> str:
    """Format a category that the user can choose, by its number, with its description."""
    indent = " " * 5
    lines = [f"  {number}. {category.name}"]
    lines += [
        indent + line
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
    head = f"  {name + ':':<13}"
    lines = value.split("\n") or [""]
    return "\n".join(
        [head + lines[0]] + [(" " * len(head) + line).rstrip() for line in lines[1:]]
    )


def format_proposal(change: RuleChange, rows: DataFrame) -> str:
    """Format a proposed change, with the transactions that it categorizes."""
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
    fields += [("Type", change.type), ("Category", change.cat)]
    if change.action == "add":
        fields.append(("Description", change.desc))
    else:
        if change.desc:
            fields.append(("Description", change.desc))
            if change.old_desc:
                fields.append(("Replaces", change.old_desc))
        fields.append(("Reason", description(change.reason)))

    lines = ["Proposal:"] + [format_field(name, value) for name, value in fields]
    lines.append(f"  Categorizes {change.categorized} transaction(s):")
    lines += [f"    {format_tx(row)}" for _, row in rows.head(MAX_LISTED).iterrows()]
    if len(rows) > MAX_LISTED:
        lines.append(f"    ... and {len(rows) - MAX_LISTED} more.")
    return "\n".join(lines)


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


class Review:
    """The review of the changes proposed by the agent, one uncategorized transaction at a time."""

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
        self.queue = (
            uncategorized.sort_values("Date", kind="stable")
            .assign(
                Id=range(1, len(uncategorized) + 1),
                Details=lambda df: [
                    details.get((a, d, lb, to_amount(m)), "")
                    for a, d, lb, m in df[
                        ["Account", "Date", "Label", "Amount"]
                    ].itertuples(index=False)
                ],
            )
            .reset_index(drop=True)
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
            print("\nInterrupted.")

    def report(self, finished: bool = True) -> None:
        """Print the statistics of the review, and how to continue it if it stopped before the
        end, e.g. when the user quits."""
        print(SEPARATOR)
        print(format_rules("added", self.added))
        print(format_rules("updated", sorted(set(self.updated))))
        print(f"Categorized {sum(self.counts.values())} transaction(s):")
        for path, count in sorted(self.counts.items()):
            print(f"- {path}: {count}")
        left = int((self.in_scope & is_uncategorized(self.tx)).sum())
        print(f"Uncategorized transaction(s) left: {left}.")
        pending = self.pending()
        if not pending.empty:
            print(
                f"Not reviewed: {len(pending)} transaction(s). To continue, run:\n\n"
                f"    {categorize_command(pending['Month'])}\n"
            )
        if self.counts:
            print("Run the command 'merge' to update total.csv.")
        if finished:
            print("Finished.")

    def review(self, row: pd.Series, left: int) -> bool:
        """Review the change proposed for a transaction.

        :return: whether to continue with the next transaction
        """
        print(SEPARATOR)
        print(f"Uncategorized transaction ({left} left):")
        print(f"  {format_tx(row)}")
        if row["Details"]:
            print(f"  Details: {row['Details']}")

        feedback: Optional[Feedback] = None
        while True:
            change, labels = self.propose(row, feedback)
            if change.action != "none" and not change.error:
                break
            # No valid proposal: the user can choose the category, or give more information
            feedback = feedback or Feedback()
            feedback.previous = (
                f"Your previous answer is no proposal, because: {change.reason}"
                if change.action == "none"
                else f"Your previous proposal is rejected: {change.summary()}:"
                f" {change.error}."
            )
            answer = self.ask_feedback(feedback, change.candidates)
            if answer == "q":
                print("Stopped.")
                return False
            if answer == "s":
                self.skipped.add(row["Label"])
                print("Skipped.")
                return True

        print(format_proposal(change, self.queue[self.queue["Label"].isin(labels)]))
        answer = choose(
            self.ask,
            "Apply this change? [y]es, [n]o, [q]uit: ",
            {"y": "y", "yes": "y", "n": "n", "no": "n", "q": "q", "quit": "q"},
            end="q",
        )
        if answer == "q":
            print("Stopped.")
            return False
        if answer == "n":
            self.skipped.update(labels)
            print("Skipped.")
            return True
        self.save(change)
        return True

    def ask_feedback(self, feedback: Feedback, candidates: List[str]) -> str:
        """Ask the user what to do with a transaction without valid proposal, and add the answer
        to the feedback for the agent.

        :param candidates: the categories that the transaction could have, according to the agent
        :return: "c" for a category chosen, "i" for more information, "s" to skip, "q" to quit
        """
        while True:
            answer = choose(
                self.ask,
                "Choose the category (c) yourself, give more information (i), skip (s)"
                " or quit (q)? [c/i/S/q]: ",
                {
                    "c": "c",
                    "choose": "c",
                    "i": "i",
                    "info": "i",
                    "s": "s",
                    "skip": "s",
                    "": "s",
                    "q": "q",
                    "quit": "q",
                },
                end="q",
            )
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
            print("Categories proposed by Claude Code:")
            for i, name in enumerate(candidates, start=1):
                print(format_category(i, self.cfg.category_dict[name]))
        numbers = f"1-{len(candidates)}, " if candidates else ""
        question = f"Category [{numbers}a name, ? to list them, Enter to go back]: "
        while True:
            try:
                answer = self.ask(question).strip()
            except EOFError:
                print()
                return None
            if not answer:
                return None
            if answer == "?":
                print(
                    textwrap.fill(
                        ", ".join(sorted(self.checker.categories)),
                        TEXT_WIDTH,
                        initial_indent="  ",
                        subsequent_indent="  ",
                        break_on_hyphens=False,
                    )
                )
            elif answer.isdigit() and 1 <= int(answer) <= len(candidates):
                return candidates[int(answer) - 1]
            elif answer in self.checker.categories:
                return answer
            else:
                print(f"Unknown category: {answer!r}.")

    def propose(
        self, row: pd.Series, feedback: Optional[Feedback] = None
    ) -> Tuple[RuleChange, List[str]]:
        """Ask the agent to propose a change for a transaction, and check it.

        :param feedback: what the user said about the transaction, if any
        :return: the last answer of the agent: an accepted change, the action "none", or a rejected
            change, with its error; and the uncategorized labels that an accepted change
            categorizes
        """
        shared = share(
            row, self.uncategorized(), self.tx, self.checker, self.similarity
        )
        rejected = None
        with tempfile.TemporaryDirectory(prefix="finance-toolkit-") as d:
            shared.write(
                Path(d), [self.cfg.category_dict[c] for c in self.cfg.categories()]
            )
            for _ in range(ATTEMPTS):
                if rejected is not None:
                    message = "Asking Claude Code for another proposal..."
                elif feedback is not None:
                    message = (
                        "Asking Claude Code again, with your answer"
                        f" (shared: {shared.summary()})..."
                    )
                else:
                    message = f"Asking Claude Code (shared: {shared.summary()})..."
                print(message, flush=True)
                output = self.agent.run(
                    prompt(row["Id"], feedback, rejected), SCHEMA, Path(d)
                )
                logging.debug(f"Agent output: {json.dumps(output)}")

                change = RuleChange.load(output)
                if change.action == "none":
                    print("No proposal:")
                    print(format_field("Reason", description(change.reason)))
                    return change, []
                labels = self.checker.check(change)
                chosen = feedback.category if feedback is not None else None
                if not change.error and chosen is not None and change.cat != chosen:
                    change.error = f"its category is not {chosen}, chosen by the user"
                if not change.error:
                    return change, labels
                print(f"Rejected proposal: {change.summary()}: {change.error}.")
                rejected = change
        print("No valid proposal.")
        return rejected, []

    def save(self, change: RuleChange) -> None:
        """Write an accepted change into the configuration file, and categorize the transactions
        in the monthly files."""
        write_rules(self.cfg.cfg_path, [change])
        labels = self.checker.apply(change)
        counts = apply_rules(month_files(self.cfg, self.months), self.checker.rules)
        add_counts(self.counts, counts)

        mask = self.in_scope & is_uncategorized(self.tx) & self.tx["Label"].isin(labels)
        outcome = self.checker.rules[change.rule - 1].outcome
        for column, value in zip(["Type", "MainCategory", "SubCategory"], outcome):
            self.tx.loc[mask, column] = value

        if change.action == "update":
            self.updated.append(change.rule)
        else:
            self.added.append(change.rule)
        verb = "updated" if change.action == "update" else "added"
        print(
            f"Saved: rule {change.rule} {verb},"
            f" {sum(counts.values())} transaction(s) categorized."
        )


def categorize(
    cfg: Configuration,
    months: Optional[Set[str]] = None,
    agent=None,
    ask: Optional[Ask] = None,
) -> None:
    """Categorize the uncategorized transactions: for each of them, the agent proposes a change of
    the auto-complete rules, and the user accepts it or not. An accepted change is written into the
    configuration file at once, and applied to the monthly files.

    :param cfg: the configuration
    :param months: the months of the transactions to categorize, e.g. {"2026-11"}, default: all
    :param agent: the coding agent, default: Claude Code
    :param ask: ask a question to the user, default: `input()`
    """
    print(f"$$$ Categorize $$$\n{SEPARATOR}")
    tx = read_month_files(month_files(cfg))
    uncategorized = tx[in_months(tx, months) & is_uncategorized(tx)]
    if uncategorized.empty:
        print("No uncategorized transaction.\nFinished.")
        return
    print(
        f"{len(uncategorized)} uncategorized transaction(s)"
        f" ({period(uncategorized['Month'].unique())})."
    )

    # The transactions that the existing rules match are categorized without the agent
    counts = apply_rules(
        month_files(cfg, months), [Rule.of(c) for c in cfg.autocomplete]
    )
    if counts:
        print(
            f"Categorized {sum(counts.values())} transaction(s) with the existing rules."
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
                "For each of the others, Claude Code proposes a change of the auto-complete"
                " rules, for you to review."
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
    print(SEPARATOR)
    print(f"{len(uncategorized)} uncategorized transaction(s) ({period(found)}).")
    if not interactive():
        print(f"To categorize them with Claude Code, run: {command}")
        return
    answer = choose(
        input,
        "Categorize them now with Claude Code, reviewing each change? [y/N]: ",
        {"y": "y", "yes": "y", "n": "n", "no": "n", "": "n"},
        end="n",
    )
    if answer == "y":
        categorize(cfg, set(found))
    else:
        print(f"Postponed. To categorize them later, run: {command}")
