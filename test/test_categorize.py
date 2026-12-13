import re
import shutil
import sys
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import pytest
import yaml

from finance_toolkit.__main__ import main
from finance_toolkit.agent import AgentError
from finance_toolkit.caisse_epargne import CaisseEpargneAccount
from finance_toolkit.categorize import (
    CHOSEN_CATEGORY,
    RULE_SCHEMA,
    RULE_TASK,
    SCHEMA,
    BankDetails,
    Categorization,
    CategorizeError,
    Rule,
    RuleChange,
    RuleChecker,
    Similarity,
    agent_available,
    apply_rules,
    categorize,
    check_outcome,
    description,
    download_details,
    format_rule,
    share,
    similar_words,
    task,
    update_rules_text,
    words,
    write_rules,
)
from finance_toolkit.models import CategorizeConfig, Category
from finance_toolkit.tx import BANKS_WITH_CATEGORIES, Configurator
from test.test_agent import fake_claude

CONFIG = """\
accounts:
  jdupont-CEP-LVR:
    company: "Caisse d'Epargne"
    type: LVR
    id: '12345678'

categories:
  - name: food/restaurant
    desc: |-
      Meals in restaurants, cafés and bars.

      Not the groceries.
  - name: food/supermarket
  - name: leisure/streaming
    desc: Subscriptions to music and videos.

categories_to_rename:

# Auto-Completion
# ---------------
auto-complete:
  # Restaurants
  - { type: expense, cat: food/restaurant, expr: '.*CAFE DU MARCHE.*' }

  # Subscriptions
  - { type: expense, cat: leisure/streaming, expr: '.*STREAMPLUS.*' }  # music and videos
  - { type: expense, cat: food/supermarket, expr: '.*SUPERMARCHE.*' }

download-dir: {download_dir}

exchange-rate:
  watched-currencies:
    - USD
"""

HEADER = "Date,Label,Amount,Currency,Type,MainCategory,SubCategory\n"

# Categorized transactions
TX_2024_10 = (
    HEADER
    + """\
2024-10-02,CB CAFE DU MARCHE FACT 021024,-3.5,EUR,expense,food,restaurant
2024-10-05,CB STREAMPLUS FAMILY FACT 051024,-12.99,EUR,expense,leisure,streaming
2024-10-12,CB LA BONNE PIZZA FACT 121024,-18.0,EUR,expense,food,restaurant
2024-10-25,VIR LIVRET A,-200.0,EUR,transfer,,
"""
)

# Uncategorized transactions: the existing rules match the one of the supermarket
TX_2024_11 = (
    HEADER
    + """\
2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,EUR,expense,unknown,unknown
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown
2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,unknown,unknown
2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,EUR,,unknown,unknown
"""
)

# The categorizations proposed by the agent, with the rules persisting them
CAT_STREAMPLUS = {
    "action": "categorize",
    "type": "expense",
    "cat": "leisure/streaming",
    "reason": "Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.",
    "rule": {"action": "update", "rule": 2, "expr": "(?i).*STREAMPL.*"},
}
CAT_PIZZA = {
    "action": "categorize",
    "type": "expense",
    "cat": "food/restaurant",
    "reason": "La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:"
    " 'CB LA BONNE PIZZA FACT 121024'.",
    "rule": {
        "action": "add",
        "expr": ".*LA BONNE PIZZA.*",
        "desc": "La Bonne Pizza is a pizzeria, where we eat out.",
    },
}
# Without rule: a transfer between people
CAT_VIR = {
    "action": "categorize",
    "type": "transfer",
    "cat": "/",
    "reason": "A refund from Jean Dupont, a transfer between people.",
}
NONE = {"action": "none", "reason": "A transfer between people, without category."}

ACCEPT = (
    "Accept the category (y), choose another category (c), give more information (i),"
    " skip (s) or quit (q)? [Y/c/i/s/q]: "
)
FEEDBACK = (
    "Choose the category (c) yourself, give more information (i), skip (s) or quit (q)?"
    " [c/i/S/q]: "
)
SAVE_RULE = (
    "Save the rule into the auto-complete (y), update it (u), or not (n)? [Y/u/n]: "
)
UPDATE = "How to update the rule? (shared with Claude Code): "
INFORMATION = "More information about the transaction (shared with Claude Code): "
EXPLANATION = (
    "Why this category? (shared with Claude Code, for the description of the rule): "
)


def category_question(candidates: int) -> str:
    numbers = f"1-{candidates}, " if candidates else ""
    return f"Category [{numbers}a name, ? to list them, Enter to go back]: "


class FakeAgent:
    """Return the given outputs, one per call, then the default output if any, or raise the given
    exceptions. Keep the prompts, the schemas and the files given to the agent."""

    def __init__(self, *outputs: Dict, default: Optional[Dict] = None):
        self.outputs = list(outputs)
        self.default = default
        self.prompts: List[str] = []
        self.schemas: List[Dict] = []
        self.files: List[Dict[str, str]] = []

    @property
    def calls(self) -> int:
        return len(self.prompts)

    def run(self, prompt, schema, cwd: Path):
        assert schema in (SCHEMA, RULE_SCHEMA)
        self.prompts.append(prompt)
        self.schemas.append(schema)
        self.files.append({p.name: p.read_text() for p in cwd.iterdir()})
        if not self.outputs and self.default is not None:
            return self.default
        output = self.outputs.pop(0)
        if isinstance(output, BaseException):
            raise output
        return output


class FakeUser:
    """Give the answers, one per question, then the end of the input."""

    def __init__(self, *answers: str):
        self.answers = list(answers)
        self.questions: List[str] = []

    def __call__(self, question: str) -> str:
        self.questions.append(question)
        if not self.answers:
            raise EOFError
        return self.answers.pop(0)


@pytest.fixture()
def root(tmp_path) -> Path:
    """A finance folder, with categorized transactions in October 2024, and uncategorized ones in
    November 2024."""
    root = tmp_path / "finance"
    download_dir = tmp_path / "download"
    root.mkdir()
    download_dir.mkdir()
    (root / "finance-tools.yml").write_text(
        CONFIG.replace("{download_dir}", str(download_dir))
    )
    for month, content in [("2024-10", TX_2024_10), ("2024-11", TX_2024_11)]:
        (root / month).mkdir()
        (root / month / f"{month}.jdupont-CEP-LVR.csv").write_text(content)
    return root


def load(root: Path):
    return Configurator.load(root / "finance-tools.yml")


def read_config(root: Path) -> str:
    return (root / "finance-tools.yml").read_text()


def read_tx(root: Path, month: str = "2024-11") -> str:
    return (root / month / f"{month}.jdupont-CEP-LVR.csv").read_text()


def write_tx(root: Path, content: str, month: str = "2024-11") -> None:
    (root / month / f"{month}.jdupont-CEP-LVR.csv").write_text(content)


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


def test_categorize(root, capsys):
    agent = FakeAgent(
        CAT_STREAMPLUS,
        CAT_PIZZA,
        dict(CAT_VIR, type="expense", cat="food/pizza"),
        CAT_VIR,
    )
    # Accepting the categorizations, and saving the rules, with Enter or y
    user = FakeUser("", "", "y", "y", "")

    categorize(load(root), agent=agent, ask=user)

    # Then the agent is asked to categorize each transaction that no rule matches, with the
    # context
    assert agent.prompts == [
        task(1),
        task(2),
        task(3),
        task(3)
        + "\nYour previous categorization is rejected: expense, food/pizza: unknown category:"
        " 'food/pizza'. Propose another categorization, or none.\n",
    ]
    # And only the data similar to each transaction is shared, without the accounts
    no_history = "Label,Type,Category,Transactions,Rule\n"
    no_rules = "Rule,Expr,Type,Category,Description\n"
    categories = (
        "Category,Description\n"
        'food/restaurant,"Meals in restaurants, cafés and bars.\n\nNot the groceries."\n'
        "food/supermarket,\n"
        "leisure/streaming,Subscriptions to music and videos.\n"
    )
    assert agent.files[0] == {
        "uncategorized.csv": "Id,Date,Label,Amount,Details\n"
        "1,2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,\n",
        "history.csv": no_history
        + "CB STREAMPLUS FAMILY FACT 051024,expense,leisure/streaming,1,2\n",
        "rules.csv": no_rules + "2,.*STREAMPLUS.*,expense,leisure/streaming,\n",
        "categories.csv": categories,
    }
    assert agent.files[1] == {
        "uncategorized.csv": "Id,Date,Label,Amount,Details\n"
        "2,2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,\n",
        "history.csv": no_history
        + "CB LA BONNE PIZZA FACT 121024,expense,food/restaurant,1,\n",
        "rules.csv": no_rules,
        "categories.csv": categories,
    }
    assert agent.files[2] == {
        "uncategorized.csv": "Id,Date,Label,Amount,Details\n"
        '3,2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,\n',
        "history.csv": no_history,
        "rules.csv": no_rules,
        "categories.csv": categories,
    }
    assert agent.files[3] == agent.files[2]

    # And the user reviews each categorization, then its rule, if any
    assert user.questions == [ACCEPT, SAVE_RULE, ACCEPT, SAVE_RULE, ACCEPT]

    # And the rules are written into the configuration, keeping its formatting
    assert read_config(root) == CONFIG.replace(
        "{download_dir}", str(root.parent / "download")
    ).replace("'.*STREAMPLUS.*'", "'(?i).*STREAMPL.*'").replace(
        "expr: '.*SUPERMARCHE.*' }\n",
        """\
expr: '.*SUPERMARCHE.*' }
  - type: expense
    cat: food/restaurant
    expr: '.*LA BONNE PIZZA.*'
    desc: |-
      La Bonne Pizza is a pizzeria, where we eat out.
""",
    )

    # And the transactions are categorized in the monthly files, with or without rule
    assert read_tx(root) == (
        HEADER
        + """\
2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,EUR,expense,leisure,streaming
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,food,restaurant
2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,food,supermarket
2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,EUR,transfer,,
"""
    )
    assert read_tx(root, "2024-10") == TX_2024_10

    # And the review is printed
    assert capsys.readouterr().out == (
        f"""\
$$$ Categorize $$$
---------------
4 uncategorized transaction(s) (2024-11).
Categorized 1 transaction(s) with the existing rules.
For each of the others, Claude Code proposes a category, and a rule for the next transactions \
of the merchant, for you to review.
---------------
Uncategorized transaction (3 left):
  2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 1 rule(s))...
Categorization:
  Type:        expense
  Category:    leisure/streaming
  Reason:      Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.
  Categorizes 1 transaction(s):
    2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99
Rule, for the next transactions:
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Categorizes 1 transaction(s):
    2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99
Saved: rule 2 updated, 1 transaction(s) categorized.
---------------
Uncategorized transaction (2 left):
  2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 0 rule(s))...
Categorization:
  Type:        expense
  Category:    food/restaurant
  Reason:      La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:
               'CB LA BONNE PIZZA FACT 121024'.
  Categorizes 1 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
Rule, for the next transactions:
  Action:      add rule 4
  Expression:  '.*LA BONNE PIZZA.*'
  Description: La Bonne Pizza is a pizzeria, where we eat out.
  Categorizes 1 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
Saved: rule 4 added, 1 transaction(s) categorized.
---------------
Uncategorized transaction (1 left):
  2024-11-28  jdupont-CEP-LVR  VIR SEPA JEAN DUPONT, REMBOURSEMENT  25.0
Asking Claude Code (shared: 1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s))...
Rejected categorization: expense, food/pizza: unknown category: 'food/pizza'.
Asking Claude Code for another categorization...
Categorization:
  Type:        transfer
  Category:    /
  Reason:      A refund from Jean Dupont, a transfer between people.
  Categorizes 1 transaction(s):
    2024-11-28  jdupont-CEP-LVR  VIR SEPA JEAN DUPONT, REMBOURSEMENT  25.0
Saved: 1 transaction(s) categorized, without rule.
---------------
Rules added: 1 (rule 4).
Rules updated: 1 (rule 2).
Categorized 4 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 4
Uncategorized transaction(s) left: 0.
Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_is_idempotent(root):
    categorize(
        load(root),
        agent=FakeAgent(CAT_STREAMPLUS, CAT_PIZZA, NONE),
        ask=FakeUser("y", "y", "y", "y", "s"),
    )
    config, tx = read_config(root), read_tx(root)

    # When running it again
    agent = FakeAgent(NONE)
    categorize(load(root), agent=agent, ask=FakeUser("s"))

    # Then the agent is only asked for the transaction left uncategorized, and nothing changes
    assert agent.prompts == [task(1)]
    assert read_config(root) == config
    assert read_tx(root) == tx


# Uncategorized transactions of November, replacing those of the fixture: two of the same merchant,
# with different labels, or only one
PIZZAS = (
    HEADER
    + """\
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown
2024-11-21,CB LA BONNE PIZZA FACT 211124,-19.0,EUR,expense,unknown,unknown
"""
)
PIZZA_ONLY = (
    HEADER
    + "2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown\n"
)


def test_categorize_without_saving_the_rule(root, capsys):
    # Given two transactions of the same merchant, with different labels
    write_tx(root, PIZZAS)
    config = read_config(root)
    agent = FakeAgent(CAT_PIZZA, CAT_PIZZA)

    # When accepting the categorizations, but not the rule
    categorize(load(root), agent=agent, ask=FakeUser("y", "n", "y", "n"))

    # Then each transaction is categorized without rule: the second one is reviewed too
    assert agent.prompts == [task(1), task(2)]
    assert read_config(root) == config
    assert read_tx(root) == PIZZAS.replace("unknown,unknown", "food,restaurant")
    out = capsys.readouterr().out
    assert (
        """\
  Categorizes 2 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
    2024-11-21  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 211124  -19.0
Saved: 1 transaction(s) categorized, without rule.
---------------
Uncategorized transaction (1 left):
"""
        in out
    )
    assert out.endswith(
        """\
---------------
Rules added: 0.
Rules updated: 0.
Categorized 2 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 2
Uncategorized transaction(s) left: 0.
Run the command 'merge' to update total.csv.
Finished.
""".replace(
            "{root}", str(root)
        )
    )


def test_categorize_the_transactions_of_the_label(root, capsys):
    # Given two transactions of the same label, with characters special in a regular expression
    content = (
        HEADER
        + """\
2024-11-05,"VIR SEPA JEAN DUPONT, REMBT (DINER)",25.0,EUR,,unknown,unknown
2024-11-28,"VIR SEPA JEAN DUPONT, REMBT (DINER)",12.0,EUR,,unknown,unknown
"""
    )
    write_tx(root, content)
    agent = FakeAgent(CAT_VIR)

    categorize(load(root), agent=agent, ask=FakeUser("y"))

    # Then they are categorized together, without rule
    assert agent.calls == 1
    assert read_tx(root) == content.replace(",,unknown,unknown", ",transfer,,")
    assert (
        """\
  Categorizes 2 transaction(s):
    2024-11-05  jdupont-CEP-LVR  VIR SEPA JEAN DUPONT, REMBT (DINER)  25.0
    2024-11-28  jdupont-CEP-LVR  VIR SEPA JEAN DUPONT, REMBT (DINER)  12.0
Saved: 2 transaction(s) categorized, without rule.
"""
        in capsys.readouterr().out
    )


def test_categorize_skip(root, capsys):
    config, tx = read_config(root), read_tx(root)
    agent = FakeAgent(CAT_STREAMPLUS, CAT_PIZZA, NONE)

    categorize(load(root), agent=agent, ask=FakeUser("s", "skip", "s"))

    # Then nothing changes, but the transaction categorized by the existing rules
    assert agent.calls == 3
    assert read_config(root) == config
    assert read_tx(root) == tx.replace(
        "-45.5,EUR,expense,unknown,unknown", "-45.5,EUR,expense,food,supermarket"
    )
    # And there is no command to continue: running it again reviews the same transactions
    out = capsys.readouterr().out
    assert out.count("Skipped.\n") == 3
    assert "Uncategorized transaction(s) left: 3.\nRun the command" in out
    assert "To continue" not in out


@pytest.mark.parametrize(
    "answers, questions",
    [
        (["y", "y", "q"], 3),
        (["y", "y"], 3),  # the end of the input
        (["y", "y", "maybe", "Q"], 4),  # an invalid answer is asked again
    ],
)
def test_categorize_quit(root, capsys, answers, questions):
    agent = FakeAgent(CAT_STREAMPLUS, CAT_PIZZA)
    user = FakeUser(*answers)

    categorize(load(root), agent=agent, ask=user)

    # Then the transactions categorized before are kept
    assert agent.calls == 2
    assert len(user.questions) == questions
    assert "'(?i).*STREAMPL.*'" in read_config(root)
    assert "PIZZA" not in read_config(root)
    assert (
        "2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown\n"
        in (read_tx(root))
    )
    # And the statistics are printed, with how to continue
    assert capsys.readouterr().out.endswith(
        f"""\
Stopped.
---------------
Rules added: 0.
Rules updated: 1 (rule 2).
Categorized 2 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 2
Uncategorized transaction(s) left: 2.
Not reviewed: 2 transaction(s). To continue, run:

    finance-toolkit categorize --month 2024-11

Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_end_of_input_for_the_rule(root, capsys):
    write_tx(root, PIZZAS)

    categorize(load(root), agent=FakeAgent(CAT_PIZZA, CAT_PIZZA), ask=FakeUser("y"))

    # Then the rule is not saved, but the transaction is categorized, before stopping
    assert "PIZZA" not in read_config(root)
    assert read_tx(root) == PIZZAS.replace(
        "-21.5,EUR,expense,unknown,unknown", "-21.5,EUR,expense,food,restaurant"
    )
    assert "Uncategorized transaction(s) left: 1.\nNot reviewed: 1" in (
        capsys.readouterr().out
    )


def test_categorize_interrupted(root, capsys):
    # Given uncategorized transactions in two months
    (root / "2024-12").mkdir()
    write_tx(
        root,
        HEADER
        + "2024-12-02,CB LIBRAIRIE FACT 021224,-12.0,EUR,expense,unknown,unknown\n",
        "2024-12",
    )

    # When interrupting the review, e.g. with Ctrl+C
    categorize(load(root), agent=FakeAgent(KeyboardInterrupt()), ask=FakeUser())

    # Then the transaction categorized by the existing rules is kept, and the command to continue
    # is for all months
    assert capsys.readouterr().out.endswith(
        f"""\
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 1 rule(s))...

Interrupted.
---------------
Rules added: 0.
Rules updated: 0.
Categorized 1 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 1
Uncategorized transaction(s) left: 4.
Not reviewed: 4 transaction(s). To continue, run:

    finance-toolkit categorize

Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_agent_failure(root, capsys):
    agent = FakeAgent(
        CAT_STREAMPLUS, AgentError("Claude Code failed (exit code 1): Limit")
    )

    with pytest.raises(AgentError):
        categorize(load(root), agent=agent, ask=FakeUser("y", "y"))

    # Then the accepted categorization is kept, and the statistics are printed, with how to
    # continue
    assert "'(?i).*STREAMPL.*'" in read_config(root)
    assert capsys.readouterr().out.endswith(
        f"""\
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 0 rule(s))...
---------------
Rules added: 0.
Rules updated: 1 (rule 2).
Categorized 2 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 2
Uncategorized transaction(s) left: 2.
Not reviewed: 2 transaction(s). To continue, run:

    finance-toolkit categorize --month 2024-11

Run the command 'merge' to update total.csv.
"""
    )


# ---------------------------------------------------------------------------------------------
# Review of a rule
# ---------------------------------------------------------------------------------------------


def test_categorize_update_the_rule(root, capsys):
    write_tx(root, PIZZAS)
    # Given a rule that the user wants more specific
    first = dict(
        CAT_PIZZA, rule={"action": "add", "expr": ".*PIZZA.*", "desc": "Pizzas."}
    )
    second = {
        "action": "add",
        "expr": ".*LA BONNE PIZZA.*",
        "desc": "La Bonne Pizza is a pizzeria, where we eat out.",
        "reason": "Only the name of the pizzeria.",
    }
    agent = FakeAgent(first, second)
    user = FakeUser("y", "u", "  only  La Bonne Pizza ", "")

    categorize(load(root), agent=agent, ask=user)

    # Then the agent is asked to update the rule, with the instruction of the user
    assert user.questions == [ACCEPT, SAVE_RULE, UPDATE, SAVE_RULE]
    assert agent.schemas == [SCHEMA, RULE_SCHEMA]
    assert agent.prompts[1] == (
        task(1)
        + "\nThe transaction is categorized: expense, food/restaurant. Your rule: add rule"
        " '.*PIZZA.*' (expense, food/restaurant), with the description: \"Pizzas.\".\n"
        'The user asks to update it: "only La Bonne Pizza"\n' + RULE_TASK + "\n"
    )
    assert agent.files[1] == agent.files[0]
    # And the updated rule is saved
    assert """\
  - type: expense
    cat: food/restaurant
    expr: '.*LA BONNE PIZZA.*'
    desc: |-
      La Bonne Pizza is a pizzeria, where we eat out.
""" in read_config(
        root
    )
    assert read_tx(root) == PIZZAS.replace("unknown,unknown", "food,restaurant")
    assert (
        """\
  Expression:  '.*PIZZA.*'
  Description: Pizzas.
  Categorizes 2 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
    2024-11-21  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 211124  -19.0
Asking Claude Code to update the rule...
Rule, for the next transactions:
  Action:      add rule 4
  Expression:  '.*LA BONNE PIZZA.*'
  Description: La Bonne Pizza is a pizzeria, where we eat out.
"""
        in capsys.readouterr().out
    )


def test_categorize_update_the_rule_until_satisfied(root):
    write_tx(root, PIZZAS)
    rules = [
        {"action": "add", "expr": f".*{expr}.*", "desc": "Pizza.", "reason": "Updated."}
        for expr in ["BONNE PIZZA", "LA BONNE PIZZA"]
    ]
    agent = FakeAgent(CAT_PIZZA, *rules)
    user = FakeUser("y", "u", "shorter", "u", "", "u", "longer", "y")

    categorize(load(root), agent=agent, ask=user)

    # Then the rule is updated twice, the empty instruction being asked again
    assert user.questions == [ACCEPT] + [SAVE_RULE, UPDATE] * 3 + [SAVE_RULE]
    assert agent.schemas == [SCHEMA, RULE_SCHEMA, RULE_SCHEMA]
    assert 'The user asks to update it: "longer"' in agent.prompts[2]
    assert "Your rule: add rule '.*BONNE PIZZA.*'" in agent.prompts[2]
    assert "expr: '.*LA BONNE PIZZA.*'" in read_config(root)


def test_categorize_update_to_no_rule(root, capsys):
    write_tx(root, PIZZA_ONLY)
    agent = FakeAgent(CAT_PIZZA, {"action": "none", "reason": "No rule wanted."})

    categorize(load(root), agent=agent, ask=FakeUser("y", "u", "no rule"))

    # Then the transaction is categorized without rule
    assert "PIZZA" not in read_config(root)
    out = capsys.readouterr().out
    assert (
        "No rule:\n"
        "  Reason:      No rule wanted.\n"
        "Saved: 1 transaction(s) categorized, without rule.\n"
    ) in out


@pytest.mark.parametrize(
    "rule, error",
    [
        (
            {"action": "add", "expr": ".*FACT.*"},
            "add rule '.*FACT.*' (expense, food/restaurant): the expression matches any"
            " label",
        ),
        (
            {"action": "add", "expr": ".*TRATTORIA.*"},
            "add rule '.*TRATTORIA.*' (expense, food/restaurant): it does not match the"
            " transaction",
        ),
        (
            {"action": "update", "rule": 3, "expr": ".*(SUPERMARCHE|NAPOLI).*"},
            "update rule 3, '.*(SUPERMARCHE|NAPOLI).*': it gives expense,"
            " food/supermarket, instead of expense, food/restaurant",
        ),
    ],
)
def test_categorize_rule_rejected(root, capsys, rule, error):
    write_tx(
        root,
        HEADER
        + """\
2024-11-14,CB PIZZERIA NAPOLI FACT 141124,-21.5,EUR,expense,unknown,unknown
2024-11-15,CB TRATTORIA ROMA FACT 151124,-15.0,EUR,expense,unknown,unknown
""",
    )
    categorization = dict(
        CAT_PIZZA, reason="Pizzeria  Napoli is a\tpizzeria.", rule=rule
    )
    valid = {"action": "add", "expr": ".*PIZZERIA NAPOLI.*", "reason": "Fixed."}
    agent = FakeAgent(categorization, valid, default=NONE)

    categorize(load(root), agent=agent, ask=FakeUser("y", "y", "s"))

    # Then the agent is asked to change the rejected rule, at once
    assert agent.schemas == [SCHEMA, RULE_SCHEMA, SCHEMA]
    assert f"\nIt is rejected: {error.split(': ', 1)[1]}.\n" in agent.prompts[1]
    assert f"Rejected rule: {error}.\nAsking Claude Code to update the rule...\n" in (
        capsys.readouterr().out
    )
    # And the new rule gets the reason of the categorization as default description
    assert yaml.safe_load(read_config(root))["auto-complete"][3] == {
        "expr": ".*PIZZERIA NAPOLI.*",
        "type": "expense",
        "cat": "food/restaurant",
        "desc": "Pizzeria  Napoli is a pizzeria.",
    }


def test_categorize_keeps_the_categorization_without_rule(root, capsys):
    # Given a caterer and a pizzeria of the same name
    write_tx(
        root,
        HEADER
        + """\
2024-11-14,CB TRAITEUR NAPOLI FACT 141124,-30.0,EUR,expense,unknown,unknown
2024-11-15,CB PIZZERIA NAPOLI FACT 151124,-21.5,EUR,expense,unknown,unknown
""",
    )
    caterer = dict(CAT_VIR, type="expense", cat="food/supermarket", reason="A caterer.")
    pizzeria = dict(
        CAT_PIZZA,
        reason="A pizzeria.",
        rule={"action": "add", "expr": ".*NAPOLI.*"},
    )
    specific = {"action": "add", "expr": ".*PIZZERIA NAPOLI.*", "reason": "Fixed."}
    agent = FakeAgent(caterer, pizzeria, specific)

    # When categorizing the caterer without rule, then the pizzeria with a rule
    categorize(load(root), agent=agent, ask=FakeUser("y", "y", "y"))

    # Then the rule cannot change the category of the caterer
    assert (
        "Rejected rule: add rule '.*NAPOLI.*' (expense, food/restaurant): it changes the"
        " category of 1 categorized label(s), e.g. 'CB TRAITEUR NAPOLI FACT 141124'.\n"
    ) in capsys.readouterr().out
    assert "expr: '.*PIZZERIA NAPOLI.*'" in read_config(root)
    assert read_tx(root) == (
        HEADER
        + """\
2024-11-14,CB TRAITEUR NAPOLI FACT 141124,-30.0,EUR,expense,food,supermarket
2024-11-15,CB PIZZERIA NAPOLI FACT 151124,-21.5,EUR,expense,food,restaurant
"""
    )


def test_categorize_rule_rejected_twice(root, capsys):
    write_tx(root, PIZZA_ONLY)
    invalid = {"action": "add", "expr": ".*FACT.*", "reason": "Generic."}
    agent = FakeAgent(dict(CAT_PIZZA, rule=invalid), invalid)

    categorize(load(root), agent=agent, ask=FakeUser("y"))

    # Then the transaction is categorized without rule
    assert agent.calls == 2
    assert "FACT" not in read_config(root)
    assert (
        "Rejected rule: add rule '.*FACT.*' (expense, food/restaurant): the expression matches"
        " any label.\n"
        "No valid rule.\n"
        "Saved: 1 transaction(s) categorized, without rule.\n"
    ) in capsys.readouterr().out


def test_categorize_update_with_description(root, capsys):
    rule = dict(
        CAT_STREAMPLUS["rule"], desc="Streamplus: music and videos, any spelling."
    )
    agent = FakeAgent(dict(CAT_STREAMPLUS, rule=rule), default=NONE)

    categorize(load(root), agent=agent, ask=FakeUser("y", "y", "s", "s"))

    # Then the rule is written in block style, with its comment, to have a description
    assert """\
  # Subscriptions
  - type: expense  # music and videos
    cat: leisure/streaming
    expr: '(?i).*STREAMPL.*'
    desc: |-
      Streamplus: music and videos, any spelling.
  - { type: expense, cat: food/supermarket, expr: '.*SUPERMARCHE.*' }
""" in read_config(
        root
    )
    assert (
        load(root).autocomplete[1].desc == "Streamplus: music and videos, any spelling."
    )
    assert (
        """\
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Description: Streamplus: music and videos, any spelling.
  Categorizes 1 transaction(s):"""
        in capsys.readouterr().out
    )


def key(text: str) -> str:
    return f"\033[34m{text}\033[0m"


def value(text: str) -> str:
    return f"\033[32m{text}\033[0m"


def system(text: str) -> str:
    return f"\033[36m{text}\033[0m"


def hint(text: str) -> str:
    return f"\033[35m{text}\033[0m"


def test_categorize_with_colors(root, terminal, capsys):
    rule = dict(CAT_STREAMPLUS["rule"], desc="Streamplus.\n\nAny spelling.")
    agent = FakeAgent(dict(CAT_STREAMPLUS, rule=rule), default=NONE)
    user = FakeUser("y", "y", "q")

    categorize(load(root), agent=agent, ask=user)
    out = capsys.readouterr().out

    # Then the questions are system messages, with their answers as hints
    assert user.questions[1] == (
        system("Save the rule into the auto-complete ")
        + hint("(y)")
        + system(", update it ")
        + hint("(u)")
        + system(", or not ")
        + hint("(n)")
        + system("? ")
        + hint("[Y/u/n]")
        + system(": ")
    )
    # And the proposals show the names of their fields as keys, with their values
    tx = "2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99"
    shared = "1 uncategorized transaction(s), 1 categorized label(s), 1 rule(s)"
    assert (
        f"""\
{system("---------------")}
{key("Uncategorized transaction (3 left):")}
  {value(tx)}
{system(f"Asking Claude Code (shared: {shared})...")}
{key("Categorization:")}
  {key("Type:")}        {value("expense")}
  {key("Category:")}    {value("leisure/streaming")}
  {key("Reason:")}      {value(CAT_STREAMPLUS["reason"])}
  {key("Categorizes 1 transaction(s):")}
    {value(tx)}
{key("Rule, for the next transactions:")}
  {key("Action:")}      {value("update rule 2")}
  {key("Expression:")}  {value("'.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'")}
  {key("Description:")} {value("Streamplus.")}

               {value("Any spelling.")}
  {key("Categorizes 1 transaction(s):")}
    {value(tx)}
{system("Saved: rule 2 updated, 1 transaction(s) categorized.")}
"""
        in out
    )
    # And the command to continue is a hint
    assert (
        system("Not reviewed: 2 transaction(s). To continue, run:")
        + f"\n\n    {hint('finance-toolkit categorize --month 2024-11')}\n"
    ) in out


def test_categorize_lists_ten_transactions_at_most(root, capsys):
    write_tx(
        root,
        HEADER
        + "".join(
            f"2024-11-{d:02},CB LA BONNE PIZZA FACT {d:02}1124,-10.0,EUR,expense,unknown,unknown\n"
            for d in range(1, 13)
        ),
    )

    categorize(load(root), agent=FakeAgent(CAT_PIZZA), ask=FakeUser("y", "y"))

    out = capsys.readouterr().out
    assert (
        "  Categorizes 12 transaction(s):\n"
        "    2024-11-01  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 011124  -10.0\n"
    ) in out
    assert (
        "    2024-11-10  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 101124  -10.0\n"
        "    ... and 2 more.\n"
        "Saved: rule 4 added, 12 transaction(s) categorized.\n"
    ) in out


# ---------------------------------------------------------------------------------------------
# Feedback of the user on a categorization
# ---------------------------------------------------------------------------------------------

# The agent cannot choose between two categories, and gives invalid ones too
NONE_PIZZA = {
    "action": "none",
    "reason": "A pizzeria, or a shop of pizzas to take away?",
    "candidates": [
        "food/restaurant",
        "food/supermarket",
        "food/restaurant",
        "food/pizza",
    ],
}


def test_categorize_choose_the_category(root, capsys):
    write_tx(root, PIZZA_ONLY)
    agent = FakeAgent(NONE_PIZZA, CAT_PIZZA)
    user = FakeUser("c", "1", "We eat  there\twith the family.", "y")

    categorize(load(root), agent=agent, ask=user)

    # Then the user chooses among the valid categories proposed, and explains why
    # And the categorization giving this category is not asked again, only its rule
    assert user.questions == [FEEDBACK, category_question(2), EXPLANATION, SAVE_RULE]
    # And the agent is asked a categorization again, with the category and the explanation, to
    # write the description of the rule
    assert agent.prompts == [
        task(1),
        task(1)
        + "\nYour previous answer is no proposal, because: A pizzeria, or a shop of pizzas to"
        " take away?\n"
        'The user chooses the category food/restaurant, because: "We eat there with the'
        ' family."\n' + CHOSEN_CATEGORY + "\n",
    ]
    assert agent.files[1] == agent.files[0]
    assert "'.*LA BONNE PIZZA.*'" in read_config(root)
    assert read_tx(root) == PIZZA_ONLY.replace("unknown,unknown", "food,restaurant")
    out = capsys.readouterr().out
    assert (
        """\
No proposal:
  Reason:      A pizzeria, or a shop of pizzas to take away?
Categories proposed by Claude Code:
  1. food/restaurant
     Meals in restaurants, cafés and bars. Not the groceries.
  2. food/supermarket
Asking Claude Code again, with your answer (shared: 1 uncategorized transaction(s), 1 \
categorized label(s), 0 rule(s))...
Categorization:
  Type:        expense
"""
        in out
    )


def test_categorize_choose_another_category(root):
    write_tx(root, PIZZA_ONLY)
    # Given a categorization without rule: the merchant is categorized by hand as a restaurant
    # in October, and a rule would change it
    supermarket = dict(CAT_VIR, type="expense", cat="food/supermarket")
    agent = FakeAgent(CAT_PIZZA, supermarket)
    user = FakeUser("c", "food/supermarket", "Take-away.")

    categorize(load(root), agent=agent, ask=user)

    # Then the agent gets its previous categorization, and the choice of the user
    assert user.questions == [ACCEPT, category_question(0), EXPLANATION]
    assert agent.prompts[1] == (
        task(1)
        + "\nYour previous categorization: expense, food/restaurant, because: "
        + CAT_PIZZA["reason"]
        + '\nThe user chooses the category food/supermarket, because: "Take-away."\n'
        + CHOSEN_CATEGORY
        + "\n"
    )
    assert read_tx(root) == PIZZA_ONLY.replace("unknown,unknown", "food,supermarket")


def test_categorize_choose_the_category_by_its_name(root, capsys):
    write_tx(root, PIZZA_ONLY)
    config = read_config(root)
    # Given an agent proposing another category than the one chosen, twice
    agent = FakeAgent(NONE, CAT_PIZZA, CAT_PIZZA, NONE)
    user = FakeUser("c", "food/supermarket", "", "i", "Take-away only.", "q")

    categorize(load(root), agent=agent, ask=user)

    # Then the categorizations are rejected
    rejected = "expense, food/restaurant: its category is not food/supermarket, chosen by the user"
    chosen = (
        "The user chooses the category food/supermarket.\n" + CHOSEN_CATEGORY + "\n"
    )
    previous = (
        "\nYour previous answer is no proposal, because: " + NONE["reason"] + "\n"
    )
    assert agent.prompts == [
        task(1),
        task(1) + previous + chosen,
        task(1)
        + previous
        + chosen
        + f"\nYour previous categorization is rejected: {rejected}. Propose another"
        " categorization, or none.\n",
        # And the user can then give more information, the category still chosen
        task(1) + f"\nYour previous categorization is rejected: {rejected}.\n"
        'The user gives more information about the transaction: "Take-away only."\n'
        + chosen,
    ]
    assert user.questions == [
        FEEDBACK,
        category_question(0),
        EXPLANATION,
        FEEDBACK,
        INFORMATION,
        FEEDBACK,
    ]
    assert read_config(root) == config
    assert read_tx(root) == PIZZA_ONLY
    out = capsys.readouterr().out
    assert (
        f"Rejected categorization: {rejected}.\nAsking Claude Code for another" in out
    )
    assert f"Rejected categorization: {rejected}.\nNo valid categorization.\n" in out
    assert "Not reviewed: 1 transaction(s)." in out


def test_categorize_give_more_information(root):
    write_tx(root, PIZZA_ONLY)
    agent = FakeAgent(NONE, CAT_PIZZA)
    user = FakeUser("i", " A  pizzeria\tin Lyon. ", "y", "y")

    categorize(load(root), agent=agent, ask=user)

    assert user.questions == [FEEDBACK, INFORMATION, ACCEPT, SAVE_RULE]
    assert agent.prompts[1] == (
        task(1)
        + "\nYour previous answer is no proposal, because: "
        + NONE["reason"]
        + "\nThe user gives more information about the transaction: "
        '"A pizzeria in Lyon."\n'
        "Categorize the transaction with this information, or return none.\n"
    )
    assert read_tx(root) == PIZZA_ONLY.replace("unknown,unknown", "food,restaurant")


def test_categorize_feedback_asked_again(root, capsys):
    write_tx(root, PIZZA_ONLY)
    agent = FakeAgent(NONE_PIZZA)
    user = FakeUser(
        "maybe",  # invalid: asked again
        "c",
        "?",  # list the categories
        "3",  # not a number of the list
        "food/pizza",  # not a category
        "",  # go back
        "i",
        " ",  # nothing: go back
        "",  # skip
    )

    categorize(load(root), agent=agent, ask=user)

    assert agent.calls == 1
    assert user.questions == (
        [FEEDBACK, FEEDBACK]
        + [category_question(2)] * 4
        + [FEEDBACK, INFORMATION, FEEDBACK]
    )
    out = capsys.readouterr().out
    assert (
        """\
  food/restaurant, food/supermarket, leisure/streaming
Unknown category: '3'.
Unknown category: 'food/pizza'.
Skipped.
"""
        in out
    )
    assert "Uncategorized transaction(s) left: 1.\nFinished." in out


@pytest.mark.parametrize("answers", [["q"], [], ["c"], ["i"]])
def test_categorize_feedback_quit(root, capsys, answers):
    # When quitting, or at the end of the input
    agent = FakeAgent(CAT_STREAMPLUS, NONE)

    categorize(load(root), agent=agent, ask=FakeUser("y", "y", *answers))

    # Then the review stops
    assert agent.calls == 2
    assert "Stopped.\n" in capsys.readouterr().out


def test_categorize_month_without_uncategorized_transactions(root, capsys):
    agent = FakeAgent()

    categorize(load(root), months={"2024-10"}, agent=agent, ask=FakeUser())

    assert agent.calls == 0
    assert capsys.readouterr().out == (
        "$$$ Categorize $$$\n---------------\nNo uncategorized transaction.\nFinished.\n"
    )


def test_categorize_with_existing_rules_only(root, capsys):
    # Given uncategorized transactions that the rules match, e.g. after adding a rule by hand
    write_tx(
        root,
        HEADER
        + "2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,unknown,unknown\n",
    )
    agent = FakeAgent()

    categorize(load(root), agent=agent, ask=FakeUser())

    # Then they are categorized without the agent
    assert agent.calls == 0
    assert read_tx(root) == (
        HEADER
        + "2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,food,supermarket\n"
    )
    assert capsys.readouterr().out == (
        f"""\
$$$ Categorize $$$
---------------
1 uncategorized transaction(s) (2024-11).
Categorized 1 transaction(s) with the existing rules.
---------------
Rules added: 0.
Rules updated: 0.
Categorized 1 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 1
Uncategorized transaction(s) left: 0.
Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_with_details_of_downloads(root, capsys):
    # Given the downloaded file of the bank, giving more details
    shutil.copy(
        Path(__file__).parent / "download" / "12345678_01112024_30112024.csv",
        root.parent / "download",
    )
    write_tx(
        root,
        HEADER
        + "2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown\n",
    )
    agent = FakeAgent(NONE)

    categorize(load(root), agent=agent, ask=FakeUser())

    details = (
        "Libelle simplifie: CAFE DU MARCHE; Type operation: Carte bancaire;"
        " Categorie: Alimentation; Sous categorie: Restaurant"
    )
    assert agent.files[0]["uncategorized.csv"] == (
        "Id,Date,Label,Amount,Details\n"
        f"1,2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,{details}\n"
    )
    assert (
        f"\n  Details: {details}\nAsking Claude Code (shared: "
        in capsys.readouterr().out
    )


# The transaction of the downloaded file, whose bank's categories are "Alimentation" and
# "Restaurant"
CAFE = "2024-11-19  jdupont-CEP-LVR  CB CAFÉ DU MARCHÉ FACT 191124  -3.5"
NO_MERCHANT = {
    "action": "none",
    "reason": "The label names no merchant.",
    "candidates": ["food/supermarket", "food/restaurant"],
}


def with_bank_categories(root: Path, defaults: str) -> None:
    """Copy the downloaded file of the bank, give default categories to its categories, and
    keep only its transaction of a café uncategorized."""
    shutil.copy(
        Path(__file__).parent / "download" / "12345678_01112024_30112024.csv",
        root.parent / "download",
    )
    with (root / "finance-tools.yml").open("a") as f:
        f.write(
            f"""
categorize:
  bank-categories:
    caisse-epargne:
{defaults}"""
        )
    write_tx(
        root,
        HEADER
        + "2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown\n",
    )


def test_categorize_with_default_category(root, capsys):
    # Given a default category for the sub-category of the bank
    with_bank_categories(root, "      Restaurant: food/restaurant\n")
    user = FakeUser("")

    # When the agent proposes none
    categorize(load(root), agent=FakeAgent(NO_MERCHANT), ask=user)

    # Then the default category is proposed instead, without rule, and saved once accepted
    assert user.questions == [ACCEPT]
    assert (
        f"""\
No proposal:
  Reason:      The label names no merchant.
Default categorization:
  Type:        expense
  Category:    food/restaurant
  Reason:      Default category of the bank's category 'Restaurant', see
               categorize.bank-categories in finance-tools.yml.
  Categorizes 1 transaction(s):
    {CAFE}
Saved: 1 transaction(s) categorized, without rule.
"""
        in capsys.readouterr().out
    )
    assert read_tx(root) == (
        HEADER
        + "2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,food,restaurant\n"
    )


def test_categorize_with_default_category_first_in_candidates(root, capsys):
    with_bank_categories(root, "      Alimentation: food/restaurant\n")

    # When the user chooses another category than the default one
    categorize(load(root), agent=FakeAgent(NO_MERCHANT), ask=FakeUser("c", "", "s"))

    # Then the default category, of the category of the bank, is the first candidate
    out = capsys.readouterr().out
    assert (
        "  Reason:      Default category of the bank's category 'Alimentation'" in out
    )
    assert (
        """\
  1. food/restaurant
     Meals in restaurants, cafés and bars. Not the groceries.
  2. food/supermarket
"""
        in out
    )


def test_categorize_without_default_category_for_a_proposal(root, capsys):
    with_bank_categories(root, "      Restaurant: food/supermarket\n")
    proposal = {
        "action": "categorize",
        "type": "expense",
        "cat": "food/restaurant",
        "reason": "Café du Marché is a café.",
    }

    categorize(load(root), agent=FakeAgent(proposal), ask=FakeUser(""))

    # Then the categorization proposed by the agent takes precedence over the default one
    out = capsys.readouterr().out
    assert "Default categorization:" not in out
    assert "  Category:    food/restaurant\n" in out
    assert read_tx(root).endswith(",expense,food,restaurant\n")


def test_categorize_without_default_category_for_the_category_chosen(root, capsys):
    with_bank_categories(root, "      Restaurant: food/restaurant\n")
    agent = FakeAgent(NO_MERCHANT, NO_MERCHANT)
    user = FakeUser("c", "food/supermarket", "Groceries.", "q")

    categorize(load(root), agent=agent, ask=user)

    # Then the category chosen by the user is not replaced by the default one
    assert user.questions == [ACCEPT, category_question(2), EXPLANATION, FEEDBACK]
    assert capsys.readouterr().out.count("Default categorization:") == 1


def test_download_details(cfg):
    cfg.accounts.append(CaisseEpargneAccount("LVR", "jdupont-CEP-LVR", "12345678"))

    details = download_details(cfg)

    # With the categories of the bank, the most specific first
    assert details[
        ("jdupont-CEP-LVR", "2024-11-09", "VIR INST Employeur SA", 3500.0)
    ] == BankDetails(
        text="Libelle simplifie: EMPLOYEUR SA; Reference: REF123456;"
        " Informations complementaires: Salaire Novembre-; Type operation: Virement recu;"
        " Categorie: Revenus et rentrees d'argent; Sous categorie: Salaires",
        bank="caisse-epargne",
        categories=["Salaires", "Revenus et rentrees d'argent"],
    )


# ---------------------------------------------------------------------------------------------
# Data shared with the agent
# ---------------------------------------------------------------------------------------------


def test_words():
    # In upper case, without accents, short words and words with digits, e.g. references
    assert words("CB Café du Marché FACT 191124 REF/AB12") == {
        "CAFE",
        "MARCHE",
        "FACT",
        "REF",
    }
    assert words("(?i).*(STREAMPL|VIDEO\\s?CLUB).*") == {"STREAMPL", "VIDEO", "CLUB"}


@pytest.mark.parametrize(
    "a, b, similar",
    [
        ("STREAMPLUS", "STREAMPLUS", True),
        ("STREAMPL", "STREAMPLUS", True),  # truncated by the bank
        ("STREAMPLUS", "STRE", True),
        ("STR", "STREAMPLUS", False),  # too short to be a truncated word
        ("STREAMPLUS", "STREAMING", False),
    ],
)
def test_similar_words(a, b, similar):
    assert similar_words(a, b) == similar
    assert similar_words(b, a) == similar


def shared(categorized, uncategorized, rules=(), target=0):
    """Return the data shared for an uncategorized transaction.

    :param categorized: the categorized transactions: (label, type, category)
    :param uncategorized: the labels of the uncategorized transactions
    :param target: the index of the uncategorized transaction to categorize
    """
    tx = pd.DataFrame(
        [(lb, t, *c.split("/")) for lb, t, c in categorized]
        + [(lb, "expense", "unknown", "unknown") for lb in uncategorized],
        columns=["Label", "Type", "MainCategory", "SubCategory"],
    ).assign(Account="jdupont-CEP-LVR")
    queue = pd.DataFrame(
        {
            "Id": range(1, len(uncategorized) + 1),
            "Account": "jdupont-CEP-LVR",
            "Date": "2024-11-05",
            "Label": uncategorized,
            "Amount": "-12.99",
            "Details": "",
        }
    )
    history = {}
    for label, tx_type, cat in categorized:
        history.setdefault(label, set()).add((tx_type, *cat.split("/")))
    checker = RuleChecker(list(rules), [], history, Counter(uncategorized))
    return share(queue.iloc[target], queue, tx, checker, Similarity(tx["Label"]))


STREAMPLUS_RULE = Rule(".*STREAMPLUS.*", "expense", "leisure/streaming")


def test_share_similar_data_only(tmp_path):
    data = shared(
        categorized=[
            (f"CB STREAMPLUS FAMILY FACT {d:02}1024", "expense", "leisure/streaming")
            for d in range(1, 6)
        ]
        + [
            ("CB LA BONNE PIZZA FACT 121024", "expense", "food/restaurant"),
            ("PRLV SEPA OPERATEUR MOBILE ECH/011024 MDT/123", "expense", "home/phone"),
            ("VIR LIVRET A", "transfer", "/"),
        ],
        uncategorized=[
            "CB BIGSTORE*STREAMPL FACT 051124",
            "CB LA BONNE PIZZA FACT 141124",
            "CB Streamplus Kids FACT 201124",
            "PRLV SEPA ASSURANCE HABITATION ECH/051124 MDT/456",
        ],
        rules=[
            Rule(".*CAFE DU MARCHE.*", "expense", "food/restaurant"),
            STREAMPLUS_RULE,
        ],
    )
    data.write(tmp_path, [Category("leisure/streaming", "Music and videos.")])

    # The labels of the merchant, truncated or in another case: 3 of the rule at most
    assert (tmp_path / "uncategorized.csv").read_text() == (
        "Id,Date,Label,Amount,Details\n"
        "1,2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,\n"
        "3,2024-11-05,CB Streamplus Kids FACT 201124,-12.99,\n"
    )
    assert (tmp_path / "history.csv").read_text() == (
        "Label,Type,Category,Transactions,Rule\n"
        "CB STREAMPLUS FAMILY FACT 011024,expense,leisure/streaming,1,2\n"
        "CB STREAMPLUS FAMILY FACT 021024,expense,leisure/streaming,1,2\n"
        "CB STREAMPLUS FAMILY FACT 031024,expense,leisure/streaming,1,2\n"
    )
    assert (tmp_path / "rules.csv").read_text() == (
        "Rule,Expr,Type,Category,Description\n2,.*STREAMPLUS.*,expense,leisure/streaming,\n"
    )
    assert data.summary() == (
        "2 uncategorized transaction(s), 3 categorized label(s), 1 rule(s)"
    )
    assert (tmp_path / "categories.csv").read_text() == (
        "Category,Description\nleisure/streaming,Music and videos.\n"
    )


def test_share_without_generic_words():
    # Given labels sharing only the words of their type of operation and SEPA fields
    data = shared(
        categorized=[
            ("PRLV SEPA OPERATEUR MOBILE ECH/011024 MDT/123", "expense", "home/phone")
        ],
        uncategorized=[
            "PRLV SEPA ASSURANCE HABITATION ECH/051124 MDT/456",
            "PRLV SEPA SALLE DE SPORT ECH/051124 MDT/789",
        ],
    )

    assert data.summary() == (
        "1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s)"
    )


def test_share_without_frequent_words():
    # Given a word in many labels, e.g. a city
    categorized = [
        (
            f"CB MERCHANT{chr(65 + i // 26)}{chr(65 + i % 26)} BORDEAUX",
            "expense",
            "food/restaurant",
        )
        for i in range(60)
    ]

    data = shared(categorized, uncategorized=["CB BOULANGERIE BORDEAUX"])

    assert data.summary() == (
        "1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s)"
    )


def test_share_at_most():
    # Given many similar transactions, categorized by hand in 6 categories
    categorized = [
        (f"CB STREAMPLUS {c}{n} FACT", "expense", f"leisure/{c}")
        for c in "abcdef"
        for n in "ghij"
    ]
    uncategorized = [f"CB STREAMPLUS FACT {d:02}1124" for d in range(1, 21)]

    data = shared(categorized, uncategorized)

    # Then 3 labels at most per category, 15 in total, and 10 other uncategorized transactions
    assert data.history["Category"].value_counts().max() == 3
    assert len(data.history) == 15
    assert list(data.uncategorized["Id"]) == list(range(1, 12))


def test_share_rarer_words_first():
    # Given a store selling many merchants, and a merchant seen once
    categorized = [
        (f"CB BIGSTORE {c}{n} FACT", "expense", f"shopping/{c}")
        for c in "abcdef"
        for n in "ghij"
    ] + [("CB STREAMPLUS FAMILY FACT 051024", "expense", "leisure/streaming")]

    data = shared(categorized, ["CB BIGSTORE*STREAMPL FACT 051124"])

    # Then the label of the merchant is shared first, before those of the store
    assert len(data.history) == 15
    assert data.history["Label"].iloc[0] == "CB STREAMPLUS FAMILY FACT 051024"


def test_share_rule_by_its_expression(tmp_path):
    # Given a rule without categorized transaction, matching another spelling of the merchant
    videoclub = Rule(
        "(?i).*VIDEO ?CLUB.*", "expense", "leisure/streaming", "Films.\n\nOn demand."
    )

    data = shared(
        [], ["CB VIDEOCLUBPLUS FACT 051124"], rules=[STREAMPLUS_RULE, videoclub]
    )
    data.write(tmp_path, [])

    assert (tmp_path / "rules.csv").read_text() == (
        "Rule,Expr,Type,Category,Description\n"
        '2,(?i).*VIDEO ?CLUB.*,expense,leisure/streaming,"Films.\n\nOn demand."\n'
    )


# ---------------------------------------------------------------------------------------------
# Checks of the changes
# ---------------------------------------------------------------------------------------------


@pytest.fixture()
def checker():
    rules = [
        Rule(".*CAFE DU MARCHE.*", "expense", "food/restaurant"),
        Rule(".*STREAMPLUS.*", "expense", "leisure/streaming"),
        Rule(".*BIGSTORE.*", "expense", "shopping/online"),
        Rule(".*STREAMPLUS KIDS.*", "expense", "leisure/streaming"),
    ]
    history = {
        "CB CAFE DU MARCHE FACT 021024": {("expense", "food", "restaurant")},
        "CB STREAMPLUS FAMILY FACT 051024": {("expense", "leisure", "streaming")},
        "CB STREAMPLUS MUSIC FACT 101024": {("expense", "leisure", "streaming")},
        "CB STREAMPLUS KIDS FACT 201024": {("expense", "leisure", "streaming")},
        "CB BIGSTORE CLOUD FACT 151024": {("expense", "shopping", "online")},
        "CB LA BONNE PIZZA FACT 121024": {("expense", "food", "restaurant")},
        "VIR LIVRET A": {("transfer", "", "")},
    }
    uncategorized = {
        "CB BIGSTORE*STREAMPL FACT 051124": 1,
        "CB Streamplus Family FACT 051224": 2,
        "CB LA BONNE PIZZA FACT 141124": 1,
        "CB CAFE DES ARTS FACT 011124": 1,
    }
    categories = [
        "food/cafe",
        "food/restaurant",
        "leisure/streaming",
        "shopping/online",
    ]
    return RuleChecker(rules, categories, history, uncategorized)


ADD_PIZZA_RULE = {
    "action": "add",
    "expr": ".*LA BONNE PIZZA.*",
    "type": "expense",
    "cat": "food/restaurant",
}


@pytest.mark.parametrize(
    "change, labels",
    [
        # Update a rule, when the bank changes the label of a merchant
        (
            {"action": "update", "rule": 2, "expr": "(?i).*STREAMPLUS.*"},
            ["CB Streamplus Family FACT 051224"],
        ),
        (
            {"action": "update", "rule": 2, "expr": ".*(STREAMPLUS|Streamplus).*"},
            ["CB Streamplus Family FACT 051224"],
        ),
        # The label of Streamplus Kids is then categorized the same way by the next rule
        (
            {
                "action": "update",
                "rule": 2,
                "expr": "(?i).*STREAMPLUS (FAMILY|MUSIC).*",
            },
            ["CB Streamplus Family FACT 051224"],
        ),
        # A label matched by a previous rule keeps its category: "CB CAFE DU MARCHE"
        (
            {
                "action": "add",
                "expr": ".*CAFE.*",
                "type": "expense",
                "cat": "food/cafe",
            },
            ["CB CAFE DES ARTS FACT 011124"],
        ),
        # Add a rule, from a transaction categorized by hand
        (ADD_PIZZA_RULE, ["CB LA BONNE PIZZA FACT 141124"]),
    ],
)
def test_check_accepted(checker, change, labels):
    exprs = [r.expr for r in checker.rules]
    change = RuleChange.load(change)

    assert checker.check(change) == labels
    assert change.error == ""
    assert change.categorized == sum(checker.uncategorized[label] for label in labels)
    # The rules are not changed until the change is applied
    assert [r.expr for r in checker.rules] == exprs

    assert checker.apply(change) == labels
    assert checker.rules[change.rule - 1].expr == change.expr
    assert all(label not in checker.uncategorized for label in labels)


@pytest.mark.parametrize(
    "change, error",
    [
        (
            {"action": "update", "rule": 2, "expr": ".*STREAMPLUS FAMILY.*"},
            "it changes the category of 1 categorized label(s),"
            " e.g. 'CB STREAMPLUS MUSIC FACT 101024'",
        ),
        (
            # The rule of Streamplus now matches the labels of the next rule, of Bigstore
            {"action": "update", "rule": 2, "expr": "(?i).*(STREAMPL|BIGSTORE).*"},
            "it changes the category of 2 categorized label(s),"
            " e.g. 'CB BIGSTORE CLOUD FACT 151024'",
        ),
        (
            {
                "action": "add",
                "expr": ".*PIZZA.*",
                "type": "expense",
                "cat": "leisure/streaming",
            },
            "it changes the category of 1 categorized label(s),"
            " e.g. 'CB LA BONNE PIZZA FACT 121024'",
        ),
        # An uncategorized label keeps the outcome of the rule matching it, rule 3, even if the
        # change categorizes another label: 'CB Streamplus Family FACT 051224'
        (
            {"action": "update", "rule": 2, "expr": "(?i).*STREAMPL.*"},
            "it changes the category of 1 categorized label(s),"
            " e.g. 'CB BIGSTORE*STREAMPL FACT 051124'",
        ),
        (
            {
                "action": "add",
                "expr": ".*VIDEOCLUB.*",
                "type": "expense",
                "cat": "leisure/streaming",
            },
            "it categorizes no uncategorized transaction",
        ),
        (
            {"action": "update", "rule": 2, "expr": ".*STREAMPLUS.*"},
            "the expression is unchanged",
        ),
        ({"action": "update", "rule": 5, "expr": ".*X.*"}, "unknown rule: 5"),
        ({"action": "update", "expr": ".*X.*"}, "unknown rule: None"),
        (
            {"action": "update", "rule": 2, "expr": ".*(STREAMPLUS.*"},
            "invalid regular expression:",
        ),
        (
            {"action": "update", "rule": 2, "expr": ".*"},
            "the expression matches any label",
        ),
        (
            {"action": "update", "rule": 2, "expr": ".+"},
            "the expression matches any label",
        ),
        (
            {"action": "update", "rule": 2, "expr": "(?s).+"},
            "the expression matches any label",
        ),
        (
            {"action": "update", "rule": 2, "expr": "(?!.*STREAMPLUS).+"},
            "the expression matches any label",
        ),
        (
            {
                "action": "add",
                "expr": ".{5,}",
                "type": "expense",
                "cat": "leisure/streaming",
            },
            "the expression matches any label",
        ),
        ({"action": "delete", "rule": 2, "expr": ".*X.*"}, "unknown action: 'delete'"),
        (
            {
                "action": "add",
                "expr": ".*PIZZA.*",
                "type": "food",
                "cat": "food/restaurant",
            },
            "unknown type: 'food'",
        ),
        (
            {
                "action": "add",
                "expr": ".*PIZZA.*",
                "type": "expense",
                "cat": "food/pizza",
            },
            "unknown category: 'food/pizza'",
        ),
        (
            {"action": "add", "expr": ".*PIZZA.*", "type": "expense", "cat": "food"},
            "invalid category: 'food', expected format: main/sub",
        ),
        (
            {"action": "add", "expr": ".*PIZZA.*", "type": "expense", "cat": "/"},
            "an expense requires a category",
        ),
    ],
)
def test_check_rejected(checker, change, error):
    rules = [r.expr for r in checker.rules]
    change = RuleChange.load(change)

    assert checker.check(change) == []

    assert change.error.startswith(error)
    assert [r.expr for r in checker.rules] == rules
    with pytest.raises(Exception, match="cannot apply a rejected change"):
        checker.apply(change)


def test_check_rule_without_category(checker):
    change = RuleChange.load({**ADD_PIZZA_RULE, "type": "transfer", "cat": "/"})

    checker.check(change)

    # Rejected: the transaction categorized by hand is an expense
    assert change.error.startswith("it changes the category of 1 categorized label(s)")


def test_check_changes_in_sequence(checker):
    first = RuleChange.load(
        {"action": "update", "rule": 2, "expr": "(?i).*STREAMPLUS.*"}
    )
    second = RuleChange.load(
        {
            "action": "add",
            "expr": "(?i).*STREAMPLUS FAMILY.*",
            "type": "expense",
            "cat": "leisure/streaming",
        }
    )

    checker.apply(first)
    checker.check(second)

    # The second change is checked against the rules changed by the first one
    assert second.error == "it categorizes no uncategorized transaction"


def test_check_labels_categorized_by_an_applied_change(checker):
    # Given a new rule, categorizing an uncategorized label
    pizza = RuleChange.load(ADD_PIZZA_RULE)
    checker.apply(pizza)
    assert pizza.rule == 5

    # Then the label is checked like the other categorized labels
    change = RuleChange.load(
        {
            "action": "update",
            "rule": 2,
            "expr": ".*(STREAMPLUS|LA BONNE PIZZA FACT 14).*",
        }
    )
    checker.check(change)
    assert change.error == (
        "it changes the category of 1 categorized label(s), e.g. 'CB LA BONNE PIZZA FACT 141124'"
    )

    # And the new rule can be updated
    change = RuleChange.load(
        {"action": "update", "rule": 5, "expr": "(?i).*BONNE PIZZA.*"}
    )
    checker.check(change)
    assert change.error == "it categorizes no uncategorized transaction"


def test_check_after_categorizing_by_hand(checker):
    change = RuleChange.load(
        {
            "action": "add",
            "expr": ".*CAFE DES ARTS.*",
            "type": "expense",
            "cat": "food/cafe",
        }
    )
    assert checker.check(change) == ["CB CAFE DES ARTS FACT 011124"]

    # When categorizing the transaction by hand, without rule
    checker.categorize(
        "CB CAFE DES ARTS FACT 011124", ("expense", "food", "restaurant")
    )

    # Then a rule must keep its category
    checker.check(change)
    assert change.error == (
        "it changes the category of 1 categorized label(s), e.g. 'CB CAFE DES ARTS FACT"
        " 011124'"
    )
    change = RuleChange.load(dict(change.__dict__, cat="food/restaurant"))
    checker.check(change)
    assert change.error == "it categorizes no uncategorized transaction"


def test_check_categorization():
    categories = {"food/restaurant"}
    assert check_outcome("expense", "food/restaurant", categories) == ""
    assert check_outcome("transfer", "/", categories) == ""
    assert check_outcome("expense", "/", categories) == "an expense requires a category"
    assert check_outcome("gift", "/", categories) == "unknown type: 'gift'"
    assert check_outcome("expense", "food", categories) == (
        "invalid category: 'food', expected format: main/sub"
    )
    assert check_outcome("expense", None, categories) == (
        "invalid category: None, expected format: main/sub"
    )
    assert check_outcome("expense", "food/cafe", categories) == (
        "unknown category: 'food/cafe'"
    )


def test_format_rule_replacing_a_description():
    change = RuleChange(
        action="update",
        expr="(?i).*STREAMPL.*",
        rule=2,
        new_desc="Streamplus, any spelling.",
        old_expr=".*STREAMPLUS.*",
        old_desc="Streamplus.",
    )

    assert format_rule(change, pd.DataFrame(columns=["Date", "Label", "Amount"])) == (
        """\
Rule, for the next transactions:
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Description: Streamplus, any spelling.
  Replaces:    Streamplus.
  Categorizes 0 transaction(s):"""
    )


def test_load_categorization():
    categorization = Categorization.load(
        {
            "action": "none",
            "reason": "Unsure.",
            "candidates": ["food/restaurant", 3, None, "food/cafe"],
        }
    )
    assert categorization.candidates == ["food/restaurant", "food/cafe"]
    assert categorization.rule is None
    # Invalid candidates are ignored
    assert Categorization.load({"action": "none", "candidates": "food/cafe"}) == (
        Categorization(action="none")
    )
    assert Categorization.load({"action": "none"}).candidates == []
    # An invalid rule is ignored
    assert Categorization.load({"action": "categorize", "rule": "X"}).rule is None


def test_load_rule_of_categorization():
    categorization = Categorization.load(
        {
            "action": "categorize",
            "type": "expense",
            "cat": "food/restaurant",
            "reason": "A\tpizzeria.",
            "rule": {"action": "add", "expr": ".*PIZZA.*", "type": "income"},
        }
    )

    # Then a new rule gets the type and the category of the categorization, and its reason as
    # description
    rule = categorization.rule
    assert (rule.action, rule.expr, rule.type, rule.cat) == (
        "add",
        ".*PIZZA.*",
        "expense",
        "food/restaurant",
    )
    assert rule.desc == "A pizzeria."
    assert categorization.rule_change({"action": "add", "desc": "Pizzas."}).desc == (
        "Pizzas."
    )
    assert categorization.outcome == ("expense", "food", "restaurant")
    assert categorization.summary() == "expense, food/restaurant"


def test_load_change():
    assert RuleChange.load({"action": "add", "reason": "Pizzas."}).desc == "Pizzas."
    assert RuleChange.load({"action": "none", "reason": "Unsure."}).desc == ""
    # The description of an update
    change = RuleChange.load(
        {"action": "update", "rule": 1, "expr": "X", "desc": " A\tB "}
    )
    assert (change.new_desc, change.desc) == (" A\tB ", "A B")
    assert RuleChange.load({"action": "update", "desc": None}).desc == ""


def test_check_update_with_description(checker):
    checker.rules[1].desc = "Music and videos,\nby subscription."
    update = {"action": "update", "rule": 2, "expr": "(?i).*STREAMPLUS.*"}

    # Given the same description, wrapped differently: it is unchanged
    change = RuleChange.load(dict(update, desc="Music and videos, by\nsubscription."))
    checker.check(change)
    assert (change.error, change.desc) == ("", "")
    assert change.old_desc == "Music and videos,\nby subscription."

    # Given a new description
    change = RuleChange.load(dict(update, desc="Music and videos, in any case."))
    checker.apply(change)
    assert change.desc == "Music and videos, in any case."
    assert change.old_desc == "Music and videos,\nby subscription."
    assert checker.rules[1].desc == change.desc


def test_description():
    assert description("") == ""
    assert description("  One line.\n") == "One line."
    # Wrapped, keeping the paragraphs, without control characters
    assert description(
        "The merchant\tis a pizzeria\x00 in Paris, categorized by hand as a restaurant in October"
        " and November.\n  \nSecond paragraph:\n'CB LA BONNE PIZZA'."
    ) == (
        "The merchant is a pizzeria in Paris, categorized by hand as a restaurant in\n"
        "October and November.\n"
        "\n"
        "Second paragraph: 'CB LA BONNE PIZZA'."
    )
    # A long word is not split
    assert description("x" * 90) == "x" * 90


# ---------------------------------------------------------------------------------------------
# Configuration file
# ---------------------------------------------------------------------------------------------


def test_update_rules_text_block_style():
    text = """\
auto-complete:
  - expr: '.*FLUNCH.*'
    type: expense
    cat: food/restaurant
    desc: We go to Flunch regularly.
  - expr: '.*FOUJITA.*'  # a Japanese restaurant
    type: expense
    cat: food/restaurant

# Download Directory
download-dir: ~/Downloads
"""
    changes = [
        RuleChange(action="update", rule=1, expr="(?i).*FLUNCH.*", reason="Lowercase."),
        RuleChange(
            action="add",
            expr=r".*L'ATELIER \d+.*",
            type="expense",
            cat="food/restaurant",
        ),
        RuleChange(action="add", expr=".*SALAIRE.*", type="income", cat="/"),
    ]

    assert (
        update_rules_text(text, changes)
        == """\
auto-complete:
  - expr: '(?i).*FLUNCH.*'
    type: expense
    cat: food/restaurant
    desc: We go to Flunch regularly.
  - expr: '.*FOUJITA.*'  # a Japanese restaurant
    type: expense
    cat: food/restaurant
  - expr: '.*L''ATELIER \\d+.*'
    type: expense
    cat: food/restaurant
  - expr: '.*SALAIRE.*'
    type: income
    cat: /

# Download Directory
download-dir: ~/Downloads
"""
    )


def test_update_rules_text_flow_style():
    text = """\
auto-complete:
  - {expr: ".*FLUNCH.*", cat: food/restaurant, type: expense, desc: Lunch}
download-dir: ~/Downloads"""
    changes = [
        RuleChange(action="update", rule=1, expr=".*FLUNCH .*"),
        RuleChange(
            action="add", expr=".*FOUJITA.*", type="expense", cat="food/restaurant"
        ),
    ]

    assert (
        update_rules_text(text, changes)
        == """\
auto-complete:
  - {expr: '.*FLUNCH .*', cat: food/restaurant, type: expense, desc: Lunch}
  - {expr: '.*FOUJITA.*', cat: food/restaurant, type: expense}
download-dir: ~/Downloads"""
    )


def test_update_rules_text_with_description():
    text = """\
auto-complete:
  - { type: expense, cat: food/restaurant, expr: '.*FLUNCH.*' }

# Download Directory
download-dir: ~/Downloads
"""
    # A new rule with a description is written in block style, even after rules in flow style
    first = RuleChange(
        action="add",
        expr=".*FOUJITA.*",
        type="expense",
        cat="food/restaurant",
        reason="A Japanese restaurant: 'CB FOUJITA'. # Not a comment\n\nSecond paragraph.",
    )
    text = update_rules_text(text, [first])
    assert (
        text
        == """\
auto-complete:
  - { type: expense, cat: food/restaurant, expr: '.*FLUNCH.*' }
  - type: expense
    cat: food/restaurant
    expr: '.*FOUJITA.*'
    desc: |-
      A Japanese restaurant: 'CB FOUJITA'. # Not a comment

      Second paragraph.

# Download Directory
download-dir: ~/Downloads
"""
    )

    # And the next one is appended after the description
    second = RuleChange(
        action="add", expr=".*SUSHI.*", type="expense", cat="food/restaurant"
    )
    assert update_rules_text(text, [second]) == text.replace(
        "      Second paragraph.\n",
        """\
      Second paragraph.
  - type: expense
    cat: food/restaurant
    expr: '.*SUSHI.*'
""",
    )
    assert yaml.safe_load(text)["auto-complete"][1]["desc"] == first.desc


def test_update_rules_text_description_of_updated_rules():
    text = """\
auto-complete:
  - expr: '.*FLUNCH.*'
    type: expense
    cat: food/restaurant
    desc: |-
      We go to Flunch regularly.

      Second paragraph.

  - expr: '.*FOUJITA.*'  # a Japanese restaurant
    type: expense
    cat: food/restaurant
  - {type: expense, cat: food/restaurant, expr: '.*SUSHI.*', desc: Sushi}
  # Comment
  - expr: '.*KEBAB.*'
    desc: Kebab  # not a block
    type: expense
    cat: food/restaurant

# Download Directory
download-dir: ~/Downloads
"""
    changes = [
        RuleChange(action="update", rule=i, expr=expr, new_desc=desc)
        for i, expr, desc in [
            (1, "(?i).*FLUNCH.*", "Flunch, in any case.\n\nSecond paragraph."),
            (2, "(?i).*FOUJITA.*", "Foujita."),
            (3, "(?i).*SUSHI.*", "Sushi,\nin any case."),
        ]
    ]

    assert (
        update_rules_text(text, changes)
        == """\
auto-complete:
  - expr: '(?i).*FLUNCH.*'
    type: expense
    cat: food/restaurant
    desc: |-
      Flunch, in any case.

      Second paragraph.

  - expr: '(?i).*FOUJITA.*'  # a Japanese restaurant
    type: expense
    cat: food/restaurant
    desc: |-
      Foujita.
  - type: expense
    cat: food/restaurant
    expr: '(?i).*SUSHI.*'
    desc: |-
      Sushi, in any case.
  # Comment
  - expr: '.*KEBAB.*'
    desc: Kebab  # not a block
    type: expense
    cat: food/restaurant

# Download Directory
download-dir: ~/Downloads
"""
    )
    # A description on one line is replaced by a block scalar, keeping its comment
    change = RuleChange(
        action="update", rule=4, expr="(?i).*KEBAB.*", new_desc="Kebab."
    )
    new_text = update_rules_text(text, [change])
    assert "    desc: |-  # not a block\n      Kebab.\n    type: expense\n" in new_text
    assert yaml.safe_load(new_text)["auto-complete"][3] == {
        "expr": "(?i).*KEBAB.*",
        "desc": "Kebab.",
        "type": "expense",
        "cat": "food/restaurant",
    }


def test_update_rules_text_description_of_rules_in_flow_sequence():
    text = (
        "auto-complete: [{expr: '.*FLUNCH.*', type: expense, cat: food/restaurant}]\n"
    )
    change = RuleChange(action="update", rule=1, expr=".*FLUNCH .*", new_desc="Flunch.")

    with pytest.raises(CategorizeError, match="unsupported format"):
        update_rules_text(text, [change])


def test_update_rules_text_without_rules():
    text = "auto-complete:\ndownload-dir: ~/Downloads\n"
    changes = [
        RuleChange(
            action="add", expr=".*FLUNCH.*", type="expense", cat="food/restaurant"
        )
    ]

    assert (
        update_rules_text(text, changes)
        == """\
auto-complete:
  - expr: '.*FLUNCH.*'
    type: expense
    cat: food/restaurant
download-dir: ~/Downloads
"""
    )


def test_update_rules_text_changes_in_sequence():
    text = "auto-complete:\n  - { type: expense, cat: food/restaurant, expr: '.*FLUNCH.*' }\n"
    changes = [
        # Two updates of a rule, the second one with a description
        RuleChange(action="update", rule=1, expr=".*FLUNCH .*"),
        RuleChange(action="update", rule=1, expr="(?i).*FLUNCH.*", new_desc="Flunch."),
        # The update of a rule added before
        RuleChange(
            action="add", expr=".*FOUJITA.*", type="expense", cat="food/restaurant"
        ),
        RuleChange(action="update", rule=2, expr="(?i).*FOUJITA.*"),
    ]

    assert (
        update_rules_text(text, changes)
        == """\
auto-complete:
  - type: expense
    cat: food/restaurant
    expr: '(?i).*FLUNCH.*'
    desc: |-
      Flunch.
  - type: expense
    cat: food/restaurant
    expr: '(?i).*FOUJITA.*'
"""
    )


@pytest.mark.parametrize("empty", ["[]", "null", "~  # no rules yet"])
def test_update_rules_text_empty_section(empty):
    text = f"auto-complete: {empty}\ndownload-dir: ~/Downloads\n"
    change = RuleChange(
        action="add", expr=".*FLUNCH.*", type="expense", cat="food/restaurant"
    )

    # Then the empty value is replaced by the rule
    comment = "  # no rules yet" if "#" in empty else ""
    assert update_rules_text(text, [change]) == (
        f"auto-complete:{comment}\n"
        "  - expr: '.*FLUNCH.*'\n"
        "    type: expense\n"
        "    cat: food/restaurant\n"
        "download-dir: ~/Downloads\n"
    )


def test_update_rules_text_invalid_section():
    text = "auto-complete: {}\n"
    change = RuleChange(
        action="add", expr=".*FLUNCH.*", type="expense", cat="food/restaurant"
    )

    with pytest.raises(CategorizeError, match="expected a list"):
        update_rules_text(text, [change])


def test_write_rules_keeps_file_if_unexpected(tmp_path, monkeypatch):
    path = tmp_path / "finance-tools.yml"
    text = "auto-complete:\n  - { type: expense, cat: food/restaurant, expr: '.*FLUNCH.*' }\n"
    path.write_text(text)
    changes = [RuleChange(action="update", rule=1, expr=".*FLUNCH .*")]
    # Given a bug producing another content
    monkeypatch.setattr(
        "finance_toolkit.categorize.update_rules_text",
        lambda t, c: t.replace("expense", "tax"),
    )

    with pytest.raises(Exception, match="failed to write the rules"):
        write_rules(path, changes)

    assert path.read_text() == text


def test_write_rules_description_of_updated_rule(tmp_path):
    path = tmp_path / "finance-tools.yml"
    path.write_text(
        "auto-complete:\n"
        "  - { type: expense, cat: food/restaurant, expr: '.*A.*' }  # comment\n"
        "  - { type: expense, cat: food/restaurant, expr: '.*B.*' }\n"
    )
    desc = "Taxe: 'A' # \"quoted\" -- {not: flow} [list] &anchor *alias |pipe >fold %"

    write_rules(
        path, [RuleChange(action="update", rule=1, expr=".*AA.*", new_desc=desc)]
    )

    assert yaml.safe_load(path.read_text())["auto-complete"] == [
        {"type": "expense", "cat": "food/restaurant", "expr": ".*AA.*", "desc": desc},
        {"type": "expense", "cat": "food/restaurant", "expr": ".*B.*"},
    ]
    assert "# comment" in path.read_text()


def test_write_rules_result_is_valid(tmp_path):
    path = tmp_path / "finance-tools.yml"
    path.write_text(
        "auto-complete:\n  - { type: expense, cat: food/restaurant, expr: '.*A.*' }\n"
    )
    reason = "Taxe: 'B' # \"quoted\" -- {not: flow} [list] &anchor *alias |pipe >fold %"

    write_rules(
        path,
        [
            RuleChange(
                action="add",
                expr="(?i).*Café 'B'.*",
                type="tax",
                cat="/",
                reason=reason,
            )
        ],
    )

    assert yaml.safe_load(path.read_text())["auto-complete"][1] == {
        "type": "tax",
        "cat": "/",
        "expr": "(?i).*Café 'B'.*",
        "desc": reason,
    }


# ---------------------------------------------------------------------------------------------
# Monthly files
# ---------------------------------------------------------------------------------------------


def test_apply_rules_keeps_other_rows(tmp_path):
    path = tmp_path / "2024-11.jdupont-CEP-LVR.csv"
    content = (
        HEADER
        + """\
2024-11-02,"CB CAFE, DU MARCHE",-3.50,EUR,expense,unknown,unknown
2024-11-03,"CB CAFE, DU MARCHE",-3.50,EUR,expense,food,bakery
2024-11-04,CB INCONNU,-1.00,EUR,expense,unknown,unknown
"""
    )
    path.write_text(content)
    rules = [Rule(".*CAFE.*", "expense", "food/restaurant")]

    assert apply_rules([path], rules) == {path: 1}
    assert path.read_text() == content.replace(
        "-3.50,EUR,expense,unknown,unknown", "-3.50,EUR,expense,food,restaurant"
    )


@pytest.mark.parametrize("line_break", ["\n", "\r\n"])
def test_apply_rules_keeps_the_text_of_other_rows(tmp_path, line_break):
    path = tmp_path / "2024-11.jdupont-CEP-LVR.csv"
    lines = [
        "Date,Label,Amount,Currency,Type,MainCategory,SubCategory",
        # Optional quotes
        '"2024-11-01","CB INCONNU","-1.00","EUR","expense","unknown","unknown"',
        '"2024-11-02","CB CAFE DU MARCHE","-3.50","EUR","expense","unknown","unknown"',
        # A quoted line break, and an empty line
        f'2024-11-03,"VIR SEPA JEAN DUPONT{line_break}REMBOURSEMENT",25.00,EUR,,unknown,unknown',
        "",
        # No line break at the end of the file
        "2024-11-04,CB CAFE DES ARTS,-2.80,EUR,expense,unknown,unknown",
    ]
    content = line_break.join(lines)
    path.write_bytes(content.encode())
    rules = [Rule(".*CAFE.*", "expense", "food/restaurant")]

    assert apply_rules([path], rules) == {path: 2}

    # Then only the records of the categorized transactions are written again
    lines[2] = "2024-11-02,CB CAFE DU MARCHE,-3.50,EUR,expense,food,restaurant"
    lines[5] = "2024-11-04,CB CAFE DES ARTS,-2.80,EUR,expense,food,restaurant"
    assert path.read_bytes().decode() == line_break.join(lines)


def test_rule_outcome():
    assert Rule(".*A.*", "transfer", "/").outcome == ("transfer", "", "")
    assert Rule(".*A.*", "expense", "food/restaurant").outcome == (
        "expense",
        "food",
        "restaurant",
    )
    assert Rule("(?i).*streamplus.*", "expense", "a/b").match("CB STREAMPLUS")
    assert not Rule(".*streamplus.*", "expense", "a/b").match("CB STREAMPLUS")


# ---------------------------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------------------------


def configure_claude(root: Path, claude: Path) -> None:
    with (root / "finance-tools.yml").open("a") as f:
        f.write(f"\ncategorize:\n  command: {claude}\n")


@pytest.fixture()
def agent(monkeypatch, tmp_path):
    """A fake agent, used instead of Claude Code, which is configured in a fake executable."""
    agent = FakeAgent(default=NONE)
    agent.claude = fake_claude(tmp_path)
    commands = []
    agent.commands = commands

    def new_agent(command):
        commands.append(command)
        return agent

    monkeypatch.setattr("finance_toolkit.categorize.ClaudeCode", new_agent)
    monkeypatch.setattr("finance_toolkit.categorize.agent_available", agent_available)
    return agent


def test_main_categorize(root, agent, monkeypatch, capsys):
    configure_claude(root, agent.claude)
    agent.outputs = [CAT_STREAMPLUS]
    user = FakeUser("", "", "s", "s")
    monkeypatch.setattr("builtins.input", user)
    argv = ["--finance-root", str(root), "categorize", "-m", "2024-11"]
    monkeypatch.setattr(sys, "argv", ["finance-toolkit"] + argv)

    main()

    assert agent.commands == [str(agent.claude)]
    assert agent.calls == 3
    assert user.questions == [ACCEPT, SAVE_RULE, FEEDBACK, FEEDBACK]
    assert "'(?i).*STREAMPL.*'" in read_config(root)
    assert "Categorized 2 transaction(s):" in capsys.readouterr().out


def test_main_categorize_failure(root, tmp_path, monkeypatch, capsys):
    claude = fake_claude(tmp_path, stderr="Not logged in", code=1)
    configure_claude(root, claude)
    config = read_config(root)
    monkeypatch.setattr(
        sys, "argv", ["finance-toolkit", "--finance-root", str(root), "categorize"]
    )

    with pytest.raises(SystemExit) as e:
        main()

    assert str(e.value) == (
        "Failed to categorize the transactions: Claude Code failed (exit code 1): Not logged in"
    )
    assert capsys.readouterr().out.endswith(
        "Not reviewed: 3 transaction(s). To continue, run:\n"
        "\n"
        "    finance-toolkit categorize --month 2024-11\n"
        "\n"
        "Run the command 'merge' to update total.csv.\n"
    )
    assert read_config(root) == config
    # Only the transaction that the existing rules match is categorized
    assert read_tx(root) == TX_2024_11.replace(
        "-45.5,EUR,expense,unknown,unknown", "-45.5,EUR,expense,food,supermarket"
    )


@pytest.fixture()
def download(root):
    """A download of transactions of October and November 2024, and of no other month."""
    shutil.rmtree(root / "2024-10")
    shutil.rmtree(root / "2024-11")
    (root / "2024-09").mkdir()
    (root / "2024-09" / "2024-09.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-09-30,CB LIBRAIRIE FACT 300924,-12.0,EUR,expense,unknown,unknown\n"
    )
    shutil.copy(
        Path(__file__).parent / "download" / "12345678_01112024_30112024.csv",
        root.parent / "download",
    )
    return root


MOVE_QUESTION = "Categorize them now with Claude Code, reviewing each one? [y/N]: "


@pytest.mark.parametrize("answer", ["y", "yes"])
def test_main_move_then_categorize(download, agent, monkeypatch, capsys, answer):
    configure_claude(download, agent.claude)
    monkeypatch.setattr("finance_toolkit.categorize.interactive", lambda: True)
    # Skipping each transaction, without proposal
    user = FakeUser(answer, *["s"] * 11)
    monkeypatch.setattr("builtins.input", user)
    argv = ["finance-toolkit", "--finance-root", str(download), "move"]
    monkeypatch.setattr(sys, "argv", argv)

    main()

    # Then the user is asked whether to categorize the transactions of the months moved
    out = capsys.readouterr().out
    summary = out.index("$$$ Summary $$$")
    question = out.index(
        "---------------\n13 uncategorized transaction(s) (2024-10 to 2024-11).\n"
    )
    assert summary < question < out.index("$$$ Categorize $$$")
    assert user.questions[0] == MOVE_QUESTION
    # Once per label: two labels have two transactions each
    assert agent.calls == 11
    # Only those: not the uncategorized transaction of September
    assert all("LIBRAIRIE" not in f["uncategorized.csv"] for f in agent.files)


@pytest.mark.parametrize("answer", ["", "n", "no", None])
def test_main_move_then_postpone(download, agent, monkeypatch, capsys, answer):
    configure_claude(download, agent.claude)
    monkeypatch.setattr("finance_toolkit.categorize.interactive", lambda: True)
    user = FakeUser() if answer is None else FakeUser(answer)
    monkeypatch.setattr("builtins.input", user)
    argv = ["finance-toolkit", "--finance-root", str(download), "move"]
    monkeypatch.setattr(sys, "argv", argv)

    main()

    assert user.questions == [MOVE_QUESTION]
    assert agent.calls == 0
    assert capsys.readouterr().out.endswith(
        "Finished.\n"
        "---------------\n"
        "13 uncategorized transaction(s) (2024-10 to 2024-11).\n"
        + ("\n" if answer is None else "")
        + "Postponed. To categorize them later, run: finance-toolkit categorize\n"
    )


def test_main_move_without_terminal(download, agent, monkeypatch, capsys):
    configure_claude(download, agent.claude)
    monkeypatch.setattr("finance_toolkit.categorize.interactive", lambda: False)
    user = FakeUser()
    monkeypatch.setattr("builtins.input", user)
    # When moving the transactions of one month
    argv = ["finance-toolkit", "--finance-root", str(download), "move", "-m", "2024-11"]
    monkeypatch.setattr(sys, "argv", argv)

    main()

    # Then the user is told how to categorize the transactions later
    assert user.questions == []
    assert agent.calls == 0
    assert capsys.readouterr().out.endswith(
        "Finished.\n"
        "---------------\n"
        "11 uncategorized transaction(s) (2024-11).\n"
        "To categorize them with Claude Code, run: finance-toolkit categorize --month 2024-11\n"
    )


def test_main_move_without_claude_code(download, agent, tmp_path, monkeypatch, capsys):
    configure_claude(download, tmp_path / "missing")
    monkeypatch.setattr("finance_toolkit.categorize.interactive", lambda: True)
    user = FakeUser()
    monkeypatch.setattr("builtins.input", user)
    argv = ["finance-toolkit", "--finance-root", str(download), "move"]
    monkeypatch.setattr(sys, "argv", argv)

    main()

    # Then nothing is asked
    assert user.questions == []
    assert capsys.readouterr().out.endswith("Finished.\n")


def test_agent_available(tmp_path):
    assert agent_available(str(fake_claude(tmp_path)))
    assert not agent_available(str(tmp_path / "missing"))


def test_categorize_config(root, sample):
    assert (
        Configurator.load(sample / "finance-tools.yml").categorize_cfg
        == CategorizeConfig()
    )

    with (root / "finance-tools.yml").open("a") as f:
        f.write("\ncategorize:\n  command: ~/bin/claude\n")
    cfg = load(root)

    assert cfg.categorize_cfg == CategorizeConfig(
        command=str(Path.home() / "bin" / "claude")
    )
    assert cfg.cfg_path == root / "finance-tools.yml"


def test_categorize_config_bank_categories(root):
    with (root / "finance-tools.yml").open("a") as f:
        f.write(
            """
categorize:
  bank-categories:
    caisse-epargne:
      Alimentation: food/supermarket
      Restaurant: food/restaurant
"""
        )

    categorize_cfg = load(root).categorize_cfg

    assert categorize_cfg.bank_categories == {
        "caisse-epargne": {
            "Alimentation": "food/supermarket",
            "Restaurant": "food/restaurant",
        },
    }
    # The most specific category of the bank first, e.g. its sub-category
    bank = "caisse-epargne"
    assert categorize_cfg.default_category(bank, ["Restaurant", "Alimentation"]) == (
        "Restaurant",
        "food/restaurant",
    )
    assert categorize_cfg.default_category(bank, ["Snack", "Alimentation"]) == (
        "Alimentation",
        "food/supermarket",
    )
    assert categorize_cfg.default_category(bank, ["Snack", "Loisirs"]) is None
    assert categorize_cfg.default_category("", []) is None


@pytest.mark.parametrize(
    "section", ["", "  bank-categories:\n", "  bank-categories:\n    caisse-epargne:\n"]
)
def test_categorize_config_without_bank_categories(root, section):
    with (root / "finance-tools.yml").open("a") as f:
        f.write(f"\ncategorize:\n{section}")

    assert load(root).categorize_cfg == CategorizeConfig(
        bank_categories={"caisse-epargne": {}} if "caisse" in section else {}
    )


def test_bank_keys():
    # Easy to write in the configuration: lower case letters and dashes
    for bank in BANKS_WITH_CATEGORIES:
        assert re.fullmatch(r"[a-z]+(-[a-z]+)*", bank)


@pytest.mark.parametrize(
    "section, error",
    [
        (
            "  bank-categories:\n    caisse-epargne:\n      Restaurant: food/cafe\n"
            "      Bar: food/cafe\n      Snack: food/snack\n",
            "Unknown categories in categorize.bank-categories: food/cafe, food/snack.",
        ),
        (
            '  bank-categories:\n    "Caisse d\'Epargne":\n      Bar: food/restaurant\n'
            "    caisse-epargne:\n    Boursorama:\n",
            "Unknown banks in categorize.bank-categories: 'Boursorama',"
            ' "Caisse d\'Epargne". Expected: caisse-epargne.',
        ),
        (
            "  bank-categories:\n    - food/restaurant\n",
            "Invalid categorize.bank-categories: expected the default categories by"
            " bank, then by category of the bank.",
        ),
        (
            "  bank-categories:\n    caisse-epargne: food/restaurant\n",
            "Invalid categorize.bank-categories: expected the default categories by"
            " bank, then by category of the bank.",
        ),
        # Not only an empty section
        (
            "  bank-categories: []\n",
            "Invalid categorize.bank-categories: expected the default categories by"
            " bank, then by category of the bank.",
        ),
        (
            "  bank-categories: false\n",
            "Invalid categorize.bank-categories: expected the default categories by"
            " bank, then by category of the bank.",
        ),
        (
            "  bank-categories:\n    caisse-epargne: []\n",
            "Invalid categorize.bank-categories: expected the default categories by"
            " bank, then by category of the bank.",
        ),
    ],
)
def test_categorize_config_invalid_bank_categories(root, section, error):
    with (root / "finance-tools.yml").open("a") as f:
        f.write(f"\ncategorize:\n{section}")

    with pytest.raises(ValueError) as e:
        load(root)
    assert str(e.value) == error
