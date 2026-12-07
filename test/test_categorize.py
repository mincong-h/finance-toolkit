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
    PROMPT,
    SCHEMA,
    CategorizeError,
    Rule,
    RuleChange,
    RuleChecker,
    Similarity,
    agent_available,
    apply_rules,
    categorize,
    description,
    download_details,
    share,
    similar_words,
    update_rules_text,
    words,
    write_rules,
)
from finance_toolkit.models import CategorizeConfig, Category
from finance_toolkit.tx import Configurator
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

# The changes proposed by the agent
UPDATE_STREAMPLUS = {
    "action": "update",
    "rule": 2,
    "expr": "(?i).*STREAMPL.*",
    "reason": "Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.",
}
ADD_PIZZA = {
    "action": "add",
    "expr": ".*LA BONNE PIZZA.*",
    "type": "expense",
    "cat": "food/restaurant",
    "reason": "La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:"
    " 'CB LA BONNE PIZZA FACT 121024'.",
}
ADD_VIR = {
    "action": "add",
    "expr": ".*VIR.*",
    "type": "expense",
    "cat": "food/restaurant",
    "reason": "A bad rule.",
}
NONE = {"action": "none", "reason": "A transfer between people, without category."}

QUESTION = "Apply this change? [y]es, [n]o, [q]uit: "
FEEDBACK = (
    "Choose the category (c) yourself, give more information (i), skip (s) or quit (q)?"
    " [c/i/S/q]: "
)
INFORMATION = "More information about the transaction (shared with Claude Code): "
EXPLANATION = (
    "Why this category? (shared with Claude Code, for the description of the rule): "
)


def category_question(candidates: int) -> str:
    numbers = f"1-{candidates}, " if candidates else ""
    return f"Category [{numbers}a name, ? to list them, Enter to go back]: "


class FakeAgent:
    """Return the given outputs, one per call, then the default output if any, or raise the given
    exceptions. Keep the prompts and the files given to the agent."""

    def __init__(self, *outputs: Dict, default: Optional[Dict] = None):
        self.outputs = list(outputs)
        self.default = default
        self.prompts: List[str] = []
        self.files: List[Dict[str, str]] = []

    @property
    def calls(self) -> int:
        return len(self.prompts)

    def run(self, prompt, schema, cwd: Path):
        assert schema == SCHEMA
        self.prompts.append(prompt)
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


def task(tx_id: int) -> str:
    return (
        PROMPT
        + f"\nThe transaction to categorize: Id {tx_id} of `uncategorized.csv`.\n"
    )


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


def test_categorize(root, capsys):
    agent = FakeAgent(UPDATE_STREAMPLUS, ADD_PIZZA, ADD_VIR, NONE)
    user = FakeUser("y", "y", "s")

    categorize(load(root), agent=agent, ask=user)

    # Then the agent is asked a change for each transaction that no rule matches, with the context
    assert agent.prompts == [
        task(1),
        task(2),
        task(3),
        task(3)
        + "\nYour previous proposal is rejected: add rule '.*VIR.*' (expense, food/restaurant):"
        " it changes the category of 1 categorized label(s), e.g. 'VIR LIVRET A'. Propose"
        " another change, or none.\n",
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

    # And the user is asked to review each valid proposal, and what to do without proposal
    assert user.questions == [QUESTION, QUESTION, FEEDBACK]

    # And the accepted changes are written into the configuration, keeping its formatting: a new
    # rule gets its reason as description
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
      La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:
      'CB LA BONNE PIZZA FACT 121024'.
""",
    )

    # And the transactions are categorized in the monthly files
    assert read_tx(root) == (
        HEADER
        + """\
2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,EUR,expense,leisure,streaming
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,food,restaurant
2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,food,supermarket
2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,EUR,,unknown,unknown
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
For each of the others, Claude Code proposes a change of the auto-complete rules, for you to review.
---------------
Uncategorized transaction (3 left):
  2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 1 rule(s))...
Proposal:
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Type:        expense
  Category:    leisure/streaming
  Reason:      Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.
  Categorizes 1 transaction(s):
    2024-11-05  jdupont-CEP-LVR  CB BIGSTORE*STREAMPL FACT 051124  -12.99
Saved: rule 2 updated, 1 transaction(s) categorized.
---------------
Uncategorized transaction (2 left):
  2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
Asking Claude Code (shared: 1 uncategorized transaction(s), 1 categorized label(s), 0 rule(s))...
Proposal:
  Action:      add rule 4
  Expression:  '.*LA BONNE PIZZA.*'
  Type:        expense
  Category:    food/restaurant
  Description: La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:
               'CB LA BONNE PIZZA FACT 121024'.
  Categorizes 1 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
Saved: rule 4 added, 1 transaction(s) categorized.
---------------
Uncategorized transaction (1 left):
  2024-11-28  jdupont-CEP-LVR  VIR SEPA JEAN DUPONT, REMBOURSEMENT  25.0
Asking Claude Code (shared: 1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s))...
Rejected proposal: add rule '.*VIR.*' (expense, food/restaurant): it changes the category of \
1 categorized label(s), e.g. 'VIR LIVRET A'.
Asking Claude Code for another proposal...
No proposal:
  Reason:      A transfer between people, without category.
Skipped.
---------------
Rules added: 1 (rule 4).
Rules updated: 1 (rule 2).
Categorized 3 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 3
Uncategorized transaction(s) left: 1.
Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_is_idempotent(root):
    categorize(
        load(root),
        agent=FakeAgent(UPDATE_STREAMPLUS, ADD_PIZZA, NONE),
        ask=FakeUser("y", "y", "s"),
    )
    config, tx = read_config(root), read_tx(root)

    # When running it again
    agent = FakeAgent(NONE)
    categorize(load(root), agent=agent, ask=FakeUser("s"))

    # Then the agent is only asked for the transaction left uncategorized, and nothing changes
    assert agent.prompts == [task(1)]
    assert read_config(root) == config
    assert read_tx(root) == tx


def test_categorize_answer_no_skips_the_transactions_of_the_proposal(root, capsys):
    # Given two transactions of the same merchant
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + """\
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown
2024-11-21,CB LA BONNE PIZZA FACT 211124,-19.0,EUR,expense,unknown,unknown
2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,EUR,,unknown,unknown
"""
    )
    config, tx = read_config(root), read_tx(root)
    agent = FakeAgent(ADD_PIZZA, NONE)

    # When refusing the rule categorizing both
    categorize(load(root), agent=agent, ask=FakeUser("n", "s"))

    # Then the second one is not proposed again, and nothing changes
    assert agent.prompts == [task(1), task(3)]
    assert read_config(root) == config
    assert read_tx(root) == tx
    out = capsys.readouterr().out
    assert (
        """\
  Categorizes 2 transaction(s):
    2024-11-14  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 141124  -21.5
    2024-11-21  jdupont-CEP-LVR  CB LA BONNE PIZZA FACT 211124  -19.0
Skipped.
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
Categorized 0 transaction(s):
Uncategorized transaction(s) left: 3.
Finished.
"""
    )


@pytest.mark.parametrize(
    "answers, questions",
    [
        (["y", "q"], 2),
        (["y"], 2),  # the end of the input
        (["y", "", "maybe", "Q"], 4),  # an invalid answer is asked again
    ],
)
def test_categorize_quit(root, capsys, answers, questions):
    agent = FakeAgent(UPDATE_STREAMPLUS, ADD_PIZZA)
    user = FakeUser(*answers)

    categorize(load(root), agent=agent, ask=user)

    # Then the changes accepted before are kept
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


def test_categorize_interrupted(root, capsys):
    # Given uncategorized transactions in two months
    (root / "2024-12").mkdir()
    (root / "2024-12" / "2024-12.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-12-02,CB LIBRAIRIE FACT 021224,-12.0,EUR,expense,unknown,unknown\n"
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
        UPDATE_STREAMPLUS, AgentError("Claude Code failed (exit code 1): Limit")
    )

    with pytest.raises(AgentError):
        categorize(load(root), agent=agent, ask=FakeUser("y"))

    # Then the accepted change is kept, and the statistics are printed, with how to continue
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


def test_categorize_completed_without_hint(root, capsys):
    # Given a review going to the end, the user refusing the proposals
    agent = FakeAgent(UPDATE_STREAMPLUS, ADD_PIZZA, NONE)

    categorize(load(root), agent=agent, ask=FakeUser("n", "n", "s"))

    # Then there is no command to continue: running it again proposes the same changes
    out = capsys.readouterr().out
    assert "Uncategorized transaction(s) left: 3.\nRun the command" in out
    assert "To continue" not in out


# The only uncategorized transaction of November, for the tests of the feedback of the user
PIZZA_ONLY = (
    HEADER
    + "2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,unknown,unknown\n"
)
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
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(PIZZA_ONLY)
    agent = FakeAgent(NONE_PIZZA, ADD_PIZZA)
    user = FakeUser("c", "1", "We eat  there\twith the family.", "y")

    categorize(load(root), agent=agent, ask=user)

    # Then the user chooses among the valid categories proposed, and explains why
    assert user.questions == [FEEDBACK, category_question(2), EXPLANATION, QUESTION]
    # And the agent is asked a change again, with the category and the explanation, to write the
    # description of the rule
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
Proposal:
  Action:      add rule 4
"""
        in out
    )


def test_categorize_choose_the_category_by_its_name(root, capsys):
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(PIZZA_ONLY)
    config = read_config(root)
    # Given an agent proposing another category than the one chosen, twice
    agent = FakeAgent(NONE, ADD_PIZZA, ADD_PIZZA, NONE)
    user = FakeUser("c", "food/supermarket", "", "i", "Take-away only.", "q")

    categorize(load(root), agent=agent, ask=user)

    # Then the proposals are rejected
    rejected = (
        "add rule '.*LA BONNE PIZZA.*' (expense, food/restaurant): its category is not"
        " food/supermarket, chosen by the user"
    )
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
        + f"\nYour previous proposal is rejected: {rejected}. Propose another change, or"
        " none.\n",
        # And the user can then give more information, the category still chosen
        task(1) + f"\nYour previous proposal is rejected: {rejected}.\n"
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
    assert f"Rejected proposal: {rejected}.\nAsking Claude Code for another" in out
    assert f"Rejected proposal: {rejected}.\nNo valid proposal.\n" in out
    assert "Not reviewed: 1 transaction(s)." in out


def test_categorize_give_more_information(root):
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(PIZZA_ONLY)
    agent = FakeAgent(NONE, ADD_PIZZA)
    user = FakeUser("i", " A  pizzeria\tin Lyon. ", "y")

    categorize(load(root), agent=agent, ask=user)

    assert user.questions == [FEEDBACK, INFORMATION, QUESTION]
    assert agent.prompts[1] == (
        task(1)
        + "\nYour previous answer is no proposal, because: "
        + NONE["reason"]
        + "\nThe user gives more information about the transaction: "
        '"A pizzeria in Lyon."\n'
        "Propose a change with this information, or none.\n"
    )
    assert read_tx(root) == PIZZA_ONLY.replace("unknown,unknown", "food,restaurant")


def test_categorize_feedback_asked_again(root, capsys):
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(PIZZA_ONLY)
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
    agent = FakeAgent(UPDATE_STREAMPLUS, NONE)

    categorize(load(root), agent=agent, ask=FakeUser("y", *answers))

    # Then the review stops
    assert agent.calls == 2
    assert "Stopped.\n" in capsys.readouterr().out


def test_categorize_update_with_description(root, capsys):
    agent = FakeAgent(
        dict(UPDATE_STREAMPLUS, desc="Streamplus: music and videos, any spelling."),
        default=NONE,
    )

    categorize(load(root), agent=agent, ask=FakeUser("y", "s", "s"))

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
  Category:    leisure/streaming
  Description: Streamplus: music and videos, any spelling.
  Reason:      Truncated label of Streamplus"""
        in capsys.readouterr().out
    )


def test_categorize_month_without_uncategorized_transactions(root, capsys):
    agent = FakeAgent()

    categorize(load(root), months={"2024-10"}, agent=agent, ask=FakeUser())

    assert agent.calls == 0
    assert capsys.readouterr().out == (
        "$$$ Categorize $$$\n---------------\nNo uncategorized transaction.\nFinished.\n"
    )


def test_categorize_with_existing_rules_only(root, capsys):
    # Given uncategorized transactions that the rules match, e.g. after adding a rule by hand
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,unknown,unknown\n"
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
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown\n"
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


def test_download_details(cfg):
    cfg.accounts.append(CaisseEpargneAccount("LVR", "jdupont-CEP-LVR", "12345678"))

    details = download_details(cfg)

    assert details[
        ("jdupont-CEP-LVR", "2024-11-09", "VIR INST Employeur SA", 3500.0)
    ] == (
        "Libelle simplifie: EMPLOYEUR SA; Reference: REF123456;"
        " Informations complementaires: Salaire Novembre-; Type operation: Virement recu;"
        " Categorie: Revenus et rentrees d'argent; Sous categorie: Salaires"
    )


def test_categorize_lists_ten_transactions_at_most(root, capsys):
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "".join(
            f"2024-11-{d:02},CB LA BONNE PIZZA FACT {d:02}1124,-10.0,EUR,expense,unknown,unknown\n"
            for d in range(1, 13)
        )
    )

    categorize(load(root), agent=FakeAgent(ADD_PIZZA), ask=FakeUser("y"))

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


def test_load_change():
    change = RuleChange.load(
        {
            "action": "none",
            "reason": "Unsure.",
            "candidates": ["food/restaurant", 3, None, "food/cafe"],
        }
    )
    assert change.candidates == ["food/restaurant", "food/cafe"]
    assert change.desc == ""
    # Invalid candidates are ignored
    assert (
        RuleChange.load({"action": "none", "candidates": "food/cafe"}).candidates == []
    )
    assert RuleChange.load({"action": "none"}).candidates == []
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
    agent.outputs = [UPDATE_STREAMPLUS]
    user = FakeUser("y", "s", "s")
    monkeypatch.setattr("builtins.input", user)
    argv = ["--finance-root", str(root), "categorize", "-m", "2024-11"]
    monkeypatch.setattr(sys, "argv", ["finance-toolkit"] + argv)

    main()

    assert agent.commands == [str(agent.claude)]
    assert agent.calls == 3
    assert user.questions == [QUESTION, FEEDBACK, FEEDBACK]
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


MOVE_QUESTION = "Categorize them now with Claude Code, reviewing each change? [y/N]: "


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
