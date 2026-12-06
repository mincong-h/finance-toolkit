"""Categorize the uncategorized transactions by improving the auto-complete rules with a coding
agent, see docs/categorize.md.

1. Collect the uncategorized transactions (category "unknown/unknown") of the monthly files.
2. Ask the agent to add or update auto-complete rules for those that no rule matches, from the
   transactions already categorized, the existing rules, and the details given by the banks in
   the downloaded files.
3. Check each change against all the transactions, and reject those changing the category of a
   categorized transaction, or categorizing no uncategorized transaction.
4. Write the accepted changes into the configuration file, keeping its formatting and comments.
5. Apply the rules to the uncategorized transactions of the monthly files.
"""

import csv
import io
import json
import logging
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

import pandas as pd
import yaml
from pandas import DataFrame

from .agent import ClaudeCode
from .models import Configuration, TxCompletion, TxType
from .pipeline import UNKNOWN_CATEGORY
from .pipeline_factory import PipelineFactory

# Type, main category and sub-category given to a transaction
Outcome = Tuple[str, str, str]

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


class CategorizeError(Exception):
    pass


# ---------------------------------------------------------------------------------------------
# Rules and their changes
# ---------------------------------------------------------------------------------------------


class Rule:
    """An auto-complete rule: the first rule whose regular expression matches the label of a
    transaction, from its start, gives its type and category."""

    def __init__(self, expr: str, tx_type: str, cat: str):
        self.expr = expr
        self.type = tx_type
        self.cat = cat
        self.regex = re.compile(expr)

    @staticmethod
    def of(completion: TxCompletion) -> "Rule":
        return Rule(
            completion.regex.pattern,
            completion.tx_type,
            f"{completion.main_category}/{completion.sub_category}",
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


@dataclass
class RuleChange:
    """A change of the rules, proposed by the agent: a new rule ("add"), or a new expression for an
    existing rule ("update")."""

    action: str
    expr: str
    reason: str = ""
    # Number of the rule, starting from 1: of the updated rule, or of the new rule once accepted
    rule: Optional[int] = None
    type: Optional[str] = None
    cat: Optional[str] = None
    # Expression of the updated rule before the change
    old_expr: str = ""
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
        )


class RuleChecker:
    """Check the rule changes against the transactions, and keep the rules with the accepted
    changes.

    A change is rejected when it changes the outcome of a categorized label: the outcome of the
    rule matching it, or for a label that no rule matches, the category given by hand. It is also
    rejected when it categorizes no uncategorized transaction.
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
        # Only the existing rules can be updated: the agent does not know the new ones
        self.initial_count = len(self.rules)
        self.categories = set(categories)
        self.history = history
        self.uncategorized = uncategorized
        self.labels = sorted(set(history) | set(uncategorized))
        self.first = {label: first_match(self.rules, label) for label in self.labels}

    def check_fields(self, change: RuleChange) -> str:
        try:
            regex = re.compile(change.expr)
        except re.error as e:
            return f"invalid regular expression: {e}"
        if not change.expr or regex.match(""):
            return "the expression matches any label"

        if change.action == "update":
            if (
                not isinstance(change.rule, int)
                or not 1 <= change.rule <= self.initial_count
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

    def check(self, change: RuleChange) -> None:
        """Check a change: set its error if it is rejected, otherwise apply it to the rules."""
        change.error = self.check_fields(change)
        if change.error:
            return

        if change.action == "add":
            new = Rule(change.expr, change.type, change.cat)
            i = len(self.rules)
            rules = self.rules + [new]
        else:
            i = change.rule - 1
            old = self.rules[i]
            change.old_expr, change.type, change.cat = old.expr, old.type, old.cat
            new = Rule(change.expr, old.type, old.cat)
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
            if label not in self.history:
                continue
            old_i, new_i = self.first[label], first[label]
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
            return

        change.categorized = sum(
            self.uncategorized[label]
            for label in changed
            if label in self.uncategorized and self.first[label] is None
        )
        if change.categorized == 0:
            change.error = "it categorizes no uncategorized transaction"
            return

        self.rules, self.first = rules, first
        change.rule = i + 1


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
You improve the auto-complete rules of Finance Toolkit, a personal finance tool, so that they \
categorize the uncategorized transactions of `uncategorized.csv`. Work only with the files of the \
current directory, and do not ask questions.

How the rules work: the expression (`Expr`) of a rule is a Python regular expression, matched \
against the label of a transaction with `re.match`: from the start of the label, and case \
sensitive unless the expression starts with `(?i)`. The first matching rule, in the order of their \
number (`Rule`), gives the type (`Type`) and the category (`Category`, as `main/sub`) of the \
transaction.

Files:
- `uncategorized.csv`: the transactions that no rule matches, with the details given by the bank \
in the downloaded file, if any (`Details`), such as a simplified label or the category of the bank.
- `history.csv`: the labels of the categorized transactions, with their type, their category, \
their number of transactions, their accounts, and the number of the rule categorizing them \
(`Rule`, empty when categorized by hand).
- `rules.csv`: the rules.
- `categories.txt`: the valid categories.

Find the uncategorized transactions that you can categorize with confidence, from:
1. An existing rule missing their label, e.g. because another bank or card spells or truncates \
the name of the merchant differently, such as "STREAMPL" or "Streamplus" instead of \
"STREAMPLUS": update its expression to match them too, e.g. with an alternation or `(?i)`.
2. Similar labels in `history.csv` categorized by hand, or several uncategorized transactions of \
the same merchant: add a rule.
3. The details given by the bank, to identify the merchant or confirm its category.

Constraints:
- Use only the categories of `categories.txt`, and the types expense, income, transfer, tax and \
credit. A type other than expense can have no category: `/`.
- An updated expression must still match all the labels that the rule matches now, and no label \
categorized differently in `history.csv`. The changes are checked: a change altering the \
category of a categorized transaction is rejected.
- Keep the expressions specific to a merchant, like the existing ones, e.g. `.*VIDEOCLUB.*`: never \
match only generic words such as "CB", "CARTE", "PRLV", "SEPA", "VIR", "FACT", a city, a date or \
a reference.
- Prefer updating the rule of a merchant to adding another rule for it, and cover all the \
transactions of a merchant with one rule.
- Leave uncategorized the transactions without a clear merchant or category, e.g. transfers \
between people, cash withdrawals, or labels made of references only.

Return the changes, each with its reason quoting the evidence, e.g. a label of `history.csv`. \
Return no change if no transaction can be categorized with confidence.
"""

SCHEMA = {
    "type": "object",
    "properties": {
        "changes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "enum": ["add", "update"]},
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
                        "description": "For 'add' only: a category of categories.txt, or '/'.",
                    },
                    "reason": {"type": "string"},
                },
                "required": ["action", "expr", "reason"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["changes"],
    "additionalProperties": False,
}


def write_workspace(
    directory: Path,
    uncategorized: DataFrame,
    categorized: DataFrame,
    checker: RuleChecker,
    categories: List[str],
) -> None:
    """Write the files read by the agent."""
    uncategorized[["Id", "Account", "Date", "Label", "Amount", "Details"]].to_csv(
        directory / "uncategorized.csv", index=False
    )

    history = (
        categorized.assign(
            Category=categorized["MainCategory"] + "/" + categorized["SubCategory"]
        )
        .groupby(["Label", "Type", "Category"])
        .agg(
            Transactions=("Account", "size"),
            Accounts=("Account", lambda a: " ".join(sorted(set(a)))),
        )
        .reset_index()
    )
    history["Rule"] = [
        "" if checker.first.get(label) is None else checker.first[label] + 1
        for label in history["Label"]
    ]
    history.to_csv(directory / "history.csv", index=False)

    pd.DataFrame(
        {
            "Rule": range(1, len(checker.rules) + 1),
            "Expr": [r.expr for r in checker.rules],
            "Type": [r.type for r in checker.rules],
            "Category": [r.cat for r in checker.rules],
        }
    ).to_csv(directory / "rules.csv", index=False)

    (directory / "categories.txt").write_text("".join(f"{c}\n" for c in categories))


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


def update_rules_text(text: str, changes: List[RuleChange]) -> str:
    """Apply the accepted changes to the YAML content of the configuration file, keeping its
    formatting and comments: an updated rule gets a new expression, and the new rules are
    appended in the style of the last rule.
    """
    root = yaml.compose(text)
    entry = next((kv for kv in root.value if kv[0].value == "auto-complete"), None)
    if entry is None:
        raise CategorizeError("no section 'auto-complete' in the configuration file")
    key, rules = entry

    edits = []  # (start, end, replacement)
    for change in [c for c in changes if c.action == "update"]:
        expr = node_value(rules.value[change.rule - 1], "expr")
        edits.append((expr.start_mark.index, expr.end_mark.index, quote(change.expr)))

    new_rules = [c for c in changes if c.action == "add"]
    if new_rules:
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
        else:  # `auto-complete:` without any rule
            prefix, flow, spaced, keys, end = (
                "  - ",
                False,
                False,
                [],
                key.end_mark.index,
            )
        if prefix.strip() != "-":
            raise CategorizeError(f"unsupported format of the rules: {prefix!r}")

        lines = []
        for change in new_rules:
            values = {
                "expr": quote(change.expr),
                "type": change.type,
                "cat": scalar(change.cat),
            }
            order = [k for k in keys if k in values] + [
                k for k in values if k not in keys
            ]
            fields = [f"{k}: {values[k]}" for k in order]
            if flow:
                item = ", ".join(fields)
                lines.append(
                    prefix + ("{ " + item + " }" if spaced else "{" + item + "}")
                )
            else:
                lines.append(prefix + ("\n" + " " * len(prefix)).join(fields))
        eol = text.find("\n", end)
        eol = len(text) if eol == -1 else eol
        edits.append((eol, eol, "".join("\n" + line for line in lines)))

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
        else:
            expected.append(
                {"expr": change.expr, "type": change.type, "cat": change.cat}
            )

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


def apply_rules(
    paths: List[Path], rules: List[Rule], dry_run: bool = False
) -> Dict[Path, int]:
    """Categorize the uncategorized transactions of the monthly files with the rules. The other
    transactions, and the formatting of the files, are kept as they are.

    :return: the number of categorized transactions, by file
    """
    counts = {}
    for path in paths:
        with path.open(newline="") as f:
            content = f.read()
        rows = list(csv.reader(io.StringIO(content)))
        if not rows:
            continue
        header = rows[0]
        try:
            label, tx_type, main, sub = (
                header.index(c)
                for c in ["Label", "Type", "MainCategory", "SubCategory"]
            )
        except ValueError:
            continue

        count = 0
        for row in rows[1:]:
            if len(row) != len(header) or (row[main], row[sub]) != (
                UNKNOWN_CATEGORY,
                UNKNOWN_CATEGORY,
            ):
                continue
            i = first_match(rules, row[label])
            if i is not None:
                row[tx_type], row[main], row[sub] = rules[i].outcome
                count += 1

        if count:
            counts[path] = count
            if not dry_run:
                newline = "\r\n" if "\r\n" in content else "\n"
                with path.open("w", newline="") as f:
                    csv.writer(f, lineterminator=newline).writerows(rows)
    return counts


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


def format_change(change: RuleChange) -> str:
    if change.error:
        target = f"rule {change.rule}" if change.action == "update" else "new rule"
        text = f"x Rejected ({target}): '{change.expr}': {change.error}."
    elif change.action == "update":
        text = (
            f"~ Rule {change.rule}: '{change.old_expr}' -> '{change.expr}'"
            f" ({change.type}, {change.cat}): {change.categorized} transaction(s)."
        )
    else:
        text = (
            f"+ Rule {change.rule}: '{change.expr}' -> {change.type}, {change.cat}:"
            f" {change.categorized} transaction(s)."
        )
    return f"{text}\n  Reason: {change.reason}" if change.reason else text


def categorize(
    cfg: Configuration,
    months: Optional[Set[str]] = None,
    dry_run: bool = False,
    agent: Optional[ClaudeCode] = None,
) -> None:
    """Categorize the uncategorized transactions, by improving the auto-complete rules with a
    coding agent, then applying them.

    :param cfg: the configuration
    :param months: the months of the transactions to categorize, e.g. {"2026-11"}, default: all
    :param dry_run: print the changes of the rules without applying them
    :param agent: the coding agent, default: Claude Code
    """
    print("$$$ Categorize $$$\n---------------")
    files = month_files(cfg)
    tx = read_month_files(files)
    in_scope = (
        tx["Month"].isin(months) if months is not None else pd.Series(True, tx.index)
    )
    uncategorized = tx[in_scope & is_uncategorized(tx)].copy()
    if uncategorized.empty:
        print("No uncategorized transaction.\nFinished.")
        return

    found = sorted(uncategorized["Month"].unique())
    period = found[0] if len(found) == 1 else f"{found[0]} to {found[-1]}"
    print(f"{len(uncategorized)} uncategorized transaction(s) ({period}).")

    categorized = tx[~is_uncategorized(tx)]
    history: Dict[str, Set[Outcome]] = {}
    for row in categorized[["Label", "Type", "MainCategory", "SubCategory"]].itertuples(
        index=False
    ):
        history.setdefault(row[0], set()).add(tuple(row[1:]))
    checker = RuleChecker(
        [Rule.of(c) for c in cfg.autocomplete],
        cfg.categories(),
        history,
        uncategorized["Label"].value_counts().to_dict(),
    )

    # The transactions that the rules match are categorized without the agent
    unmatched = uncategorized[
        [checker.first[label] is None for label in uncategorized["Label"]]
    ]
    changes: List[RuleChange] = []
    if not unmatched.empty:
        details = download_details(cfg)
        unmatched = unmatched.assign(
            Id=range(1, len(unmatched) + 1),
            Details=[
                details.get((a, d, lb, to_amount(m)), "")
                for a, d, lb, m in unmatched[
                    ["Account", "Date", "Label", "Amount"]
                ].itertuples(index=False)
            ],
        )
        print(
            f"Asking Claude Code to improve the auto-complete rules for {len(unmatched)} of them,"
            " it can take a few minutes...",
            flush=True,
        )
        with tempfile.TemporaryDirectory(prefix="finance-toolkit-") as d:
            write_workspace(Path(d), unmatched, categorized, checker, cfg.categories())
            output = (agent or ClaudeCode(cfg.categorize_cfg.command)).run(
                PROMPT, SCHEMA, Path(d)
            )
        logging.debug(f"Agent output: {json.dumps(output)}")
        changes = [RuleChange.load(c) for c in output.get("changes", [])]
        for change in changes:
            checker.check(change)

    accepted = [c for c in changes if not c.error]
    print("---------------")
    print(
        f"Rule changes: {len(accepted)} accepted, {len(changes) - len(accepted)} rejected."
    )
    for change in changes:
        print(format_change(change))
    print("---------------")

    if accepted and not dry_run:
        write_rules(cfg.cfg_path, accepted)
        print(f"Updated: {cfg.cfg_path}")
    counts = apply_rules(month_files(cfg, months), checker.rules, dry_run)
    verb = "Would categorize" if dry_run else "Categorized"
    print(f"{verb} {sum(counts.values())} transaction(s):")
    for path, count in sorted(counts.items()):
        print(f"- {path}: {count}")
    print(
        f"Uncategorized transaction(s) left: {len(uncategorized) - sum(counts.values())}."
    )
    if dry_run:
        print("Dry run: nothing is changed.")
    elif counts:
        print("Run the command 'merge' to update total.csv.")
    print("Finished.")
