import json
import shutil
import sys
from pathlib import Path
from typing import Dict, List

import pytest
import yaml

from finance_toolkit.__main__ import main
from finance_toolkit.caisse_epargne import CaisseEpargneAccount
from finance_toolkit.categorize import (
    PROMPT,
    SCHEMA,
    Rule,
    RuleChange,
    RuleChecker,
    apply_rules,
    categorize,
    download_details,
    update_rules_text,
    write_rules,
)
from finance_toolkit.models import CategorizeConfig
from finance_toolkit.tx import Configurator
from test.test_agent import fake_claude, result

CONFIG = """\
accounts:
  jdupont-CEP-LVR:
    company: "Caisse d'Epargne"
    type: LVR
    id: '12345678'

categories:
  - food/restaurant
  - food/supermarket
  - leisure/streaming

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

# Uncategorized transactions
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
CHANGES = [
    {
        "action": "update",
        "rule": 2,
        "expr": "(?i).*STREAMPL.*",
        "reason": "Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.",
    },
    {
        "action": "add",
        "expr": ".*LA BONNE PIZZA.*",
        "type": "expense",
        "cat": "food/restaurant",
        "reason": "Categorized by hand: 'CB LA BONNE PIZZA FACT 121024'.",
    },
    {
        "action": "add",
        "expr": ".*VIR.*",
        "type": "expense",
        "cat": "food/restaurant",
        "reason": "A bad rule.",
    },
]


class FakeAgent:
    """Return the given changes, and keep the files given to the agent."""

    def __init__(self, changes: List[Dict]):
        self.changes = changes
        self.files: Dict[str, str] = {}
        self.calls = 0

    def run(self, prompt, schema, cwd: Path):
        assert prompt == PROMPT
        assert schema == SCHEMA
        self.calls += 1
        self.files = {p.name: p.read_text() for p in cwd.iterdir()}
        return {"changes": self.changes}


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


# ---------------------------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------------------------


def test_categorize(root, capsys):
    agent = FakeAgent(CHANGES)

    categorize(load(root), agent=agent)

    # Then the agent gets the transactions that no rule matches, and the context
    assert agent.files["uncategorized.csv"] == (
        "Id,Account,Date,Label,Amount,Details\n"
        "1,jdupont-CEP-LVR,2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,\n"
        "2,jdupont-CEP-LVR,2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,\n"
        '3,jdupont-CEP-LVR,2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,\n'
    )
    assert agent.files["history.csv"] == (
        "Label,Type,Category,Transactions,Accounts,Rule\n"
        "CB CAFE DU MARCHE FACT 021024,expense,food/restaurant,1,jdupont-CEP-LVR,1\n"
        "CB LA BONNE PIZZA FACT 121024,expense,food/restaurant,1,jdupont-CEP-LVR,\n"
        "CB STREAMPLUS FAMILY FACT 051024,expense,leisure/streaming,1,jdupont-CEP-LVR,2\n"
        "VIR LIVRET A,transfer,/,1,jdupont-CEP-LVR,\n"
    )
    assert agent.files["rules.csv"] == (
        "Rule,Expr,Type,Category\n"
        "1,.*CAFE DU MARCHE.*,expense,food/restaurant\n"
        "2,.*STREAMPLUS.*,expense,leisure/streaming\n"
        "3,.*SUPERMARCHE.*,expense,food/supermarket\n"
    )
    assert agent.files["categories.txt"] == (
        "food/restaurant\nfood/supermarket\nleisure/streaming\n"
    )

    # And the accepted changes are written into the configuration, keeping its formatting
    assert (root / "finance-tools.yml").read_text() == CONFIG.replace(
        "{download_dir}", str(root.parent / "download")
    ).replace("'.*STREAMPLUS.*'", "'(?i).*STREAMPL.*'").replace(
        "expr: '.*SUPERMARCHE.*' }\n",
        "expr: '.*SUPERMARCHE.*' }\n"
        "  - { type: expense, cat: food/restaurant, expr: '.*LA BONNE PIZZA.*' }\n",
    )

    # And the rules are applied to the uncategorized transactions
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == (
        HEADER
        + """\
2024-11-05,CB BIGSTORE*STREAMPL FACT 051124,-12.99,EUR,expense,leisure,streaming
2024-11-14,CB LA BONNE PIZZA FACT 141124,-21.5,EUR,expense,food,restaurant
2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,food,supermarket
2024-11-28,"VIR SEPA JEAN DUPONT, REMBOURSEMENT",25.0,EUR,,unknown,unknown
"""
    )
    assert (root / "2024-10" / "2024-10.jdupont-CEP-LVR.csv").read_text() == TX_2024_10

    # And a report is printed
    assert capsys.readouterr().out == (
        f"""\
$$$ Categorize $$$
---------------
4 uncategorized transaction(s) (2024-11).
Asking Claude Code to improve the auto-complete rules for 3 of them, it can take a few minutes...
---------------
Rule changes: 2 accepted, 1 rejected.
~ Rule 2: '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*' (expense, leisure/streaming): 1 transaction(s).
  Reason: Truncated label of Streamplus, see 'CB STREAMPLUS FAMILY FACT 051024'.
+ Rule 4: '.*LA BONNE PIZZA.*' -> expense, food/restaurant: 1 transaction(s).
  Reason: Categorized by hand: 'CB LA BONNE PIZZA FACT 121024'.
x Rejected (new rule): '.*VIR.*': it changes the category of 1 categorized label(s), e.g. \
'VIR LIVRET A'.
  Reason: A bad rule.
---------------
Updated: {root}/finance-tools.yml
Categorized 3 transaction(s):
- {root}/2024-11/2024-11.jdupont-CEP-LVR.csv: 3
Uncategorized transaction(s) left: 1.
Run the command 'merge' to update total.csv.
Finished.
"""
    )


def test_categorize_is_idempotent(root):
    categorize(load(root), agent=FakeAgent(CHANGES))
    config = (root / "finance-tools.yml").read_text()
    tx = (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text()

    # When proposing the same changes again: they categorize nothing more
    agent = FakeAgent(CHANGES)
    categorize(load(root), agent=agent)

    assert agent.calls == 1  # for the transfer left uncategorized
    assert (root / "finance-tools.yml").read_text() == config
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == tx


def test_categorize_dry_run(root, capsys):
    categorize(load(root), dry_run=True, agent=FakeAgent(CHANGES))

    # Nothing is changed
    assert "'.*STREAMPLUS.*'" in (root / "finance-tools.yml").read_text()
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == TX_2024_11
    out = capsys.readouterr().out
    assert f"Would categorize 3 transaction(s):\n- {root}/2024-11/" in out
    assert out.endswith("Dry run: nothing is changed.\nFinished.\n")


def test_categorize_month_without_uncategorized_transactions(root, capsys):
    agent = FakeAgent(CHANGES)

    categorize(load(root), months={"2024-10"}, agent=agent)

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
    agent = FakeAgent(CHANGES)

    categorize(load(root), agent=agent)

    # Then they are categorized without the agent
    assert agent.calls == 0
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == (
        HEADER
        + "2024-11-20,CB SUPERMARCHE CENTRAL FACT 201124,-45.5,EUR,expense,food,supermarket\n"
    )
    assert "Rule changes: 0 accepted, 0 rejected.\n" in capsys.readouterr().out


def test_categorize_with_details_of_downloads(root):
    # Given the downloaded file of the bank, giving more details
    shutil.copy(
        Path(__file__).parent / "download" / "12345678_01112024_30112024.csv",
        root.parent / "download",
    )
    (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,EUR,expense,unknown,unknown\n"
    )
    agent = FakeAgent([])

    categorize(load(root), agent=agent)

    assert agent.files["uncategorized.csv"] == (
        "Id,Account,Date,Label,Amount,Details\n"
        "1,jdupont-CEP-LVR,2024-11-19,CB CAFÉ DU MARCHÉ FACT 191124,-3.5,"
        "Libelle simplifie: CAFE DU MARCHE; Type operation: Carte bancaire;"
        " Categorie: Alimentation; Sous categorie: Restaurant\n"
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


@pytest.mark.parametrize(
    "change, categorized",
    [
        # Update a rule, when the bank changes the label of a merchant
        ({"action": "update", "rule": 2, "expr": "(?i).*STREAMPLUS.*"}, 2),
        ({"action": "update", "rule": 2, "expr": ".*(STREAMPLUS|Streamplus).*"}, 2),
        # The label of Streamplus Kids is then categorized the same way by the next rule
        (
            {
                "action": "update",
                "rule": 2,
                "expr": "(?i).*STREAMPLUS (FAMILY|MUSIC).*",
            },
            2,
        ),
        # A label matched by a previous rule keeps its category: "CB CAFE DU MARCHE"
        (
            {
                "action": "add",
                "expr": ".*CAFE.*",
                "type": "expense",
                "cat": "food/cafe",
            },
            1,
        ),
        # Add a rule, from a transaction categorized by hand
        (
            {
                "action": "add",
                "expr": ".*LA BONNE PIZZA.*",
                "type": "expense",
                "cat": "food/restaurant",
            },
            1,
        ),
    ],
)
def test_check_accepted(checker, change, categorized):
    change = RuleChange.load(change)

    checker.check(change)

    assert change.error == ""
    assert change.categorized == categorized
    assert checker.rules[change.rule - 1].expr == change.expr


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
            "it changes the category of 1 categorized label(s),"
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

    checker.check(change)

    assert change.error.startswith(error)
    assert [r.expr for r in checker.rules] == rules


def test_check_rule_without_category(checker):
    change = RuleChange.load(
        {"action": "add", "expr": ".*LA BONNE PIZZA.*", "type": "transfer", "cat": "/"}
    )

    checker.check(change)

    # Rejected: the transaction categorized by hand is an expense
    assert change.error.startswith("it changes the category of 1 categorized label(s)")


def test_check_changes_in_sequence(checker):
    first = RuleChange.load({"action": "update", "rule": 2, "expr": "(?i).*STREAMP.*"})
    second = RuleChange.load(
        {
            "action": "add",
            "expr": "(?i).*STREAMPL.*",
            "type": "expense",
            "cat": "leisure/streaming",
        }
    )

    checker.check(first)
    checker.check(second)

    # The second change is checked against the rules changed by the first one
    assert first.error == ""
    assert second.error == "it categorizes no uncategorized transaction"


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
        RuleChange(action="update", rule=1, expr="(?i).*FLUNCH.*"),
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


def test_write_rules_result_is_valid(tmp_path):
    path = tmp_path / "finance-tools.yml"
    path.write_text(
        "auto-complete:\n  - { type: expense, cat: food/restaurant, expr: '.*A.*' }\n"
    )

    write_rules(
        path, [RuleChange(action="add", expr="(?i).*Café 'B'.*", type="tax", cat="/")]
    )

    assert yaml.safe_load(path.read_text())["auto-complete"][1] == {
        "type": "tax",
        "cat": "/",
        "expr": "(?i).*Café 'B'.*",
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

    assert apply_rules([path], rules, dry_run=True) == {path: 1}
    assert path.read_text() == content

    assert apply_rules([path], rules) == {path: 1}
    assert path.read_text() == content.replace(
        "-3.50,EUR,expense,unknown,unknown", "-3.50,EUR,expense,food,restaurant"
    )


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


def configure_claude(root: Path, claude: Path, after_move: bool = False) -> None:
    with (root / "finance-tools.yml").open("a") as f:
        f.write(
            f"\ncategorize:\n  after-move: {str(after_move).lower()}\n  command: {claude}\n"
        )


def test_main_categorize(root, tmp_path, monkeypatch, capsys):
    claude = fake_claude(
        tmp_path, stdout=result(structured_output={"changes": CHANGES})
    )
    configure_claude(root, claude)
    monkeypatch.setattr(
        sys, "argv", ["finance-toolkit", "--finance-root", str(root), "categorize"]
    )

    main()

    assert "'(?i).*STREAMPL.*'" in (root / "finance-tools.yml").read_text()
    out = capsys.readouterr().out
    assert "Rule changes: 2 accepted, 1 rejected." in out
    assert "Categorized 3 transaction(s):" in out


@pytest.mark.parametrize("option", ["-n", "--dry-run"])
def test_main_categorize_dry_run_for_month(root, tmp_path, monkeypatch, capsys, option):
    claude = fake_claude(
        tmp_path, stdout=result(structured_output={"changes": CHANGES})
    )
    configure_claude(root, claude)
    config = (root / "finance-tools.yml").read_text()
    argv = ["--finance-root", str(root), "categorize", "-m", "2024-11", option]
    monkeypatch.setattr(sys, "argv", ["finance-toolkit"] + argv)

    main()

    assert (root / "finance-tools.yml").read_text() == config
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == TX_2024_11
    assert "Dry run: nothing is changed." in capsys.readouterr().out


def test_main_categorize_failure(root, tmp_path, monkeypatch):
    claude = fake_claude(tmp_path, stderr="Not logged in", code=1)
    configure_claude(root, claude)
    config = (root / "finance-tools.yml").read_text()
    monkeypatch.setattr(
        sys, "argv", ["finance-toolkit", "--finance-root", str(root), "categorize"]
    )

    with pytest.raises(SystemExit) as e:
        main()

    assert str(e.value) == (
        "Failed to categorize the transactions: Claude Code failed (exit code 1): Not logged in"
    )
    assert (root / "finance-tools.yml").read_text() == config
    assert (root / "2024-11" / "2024-11.jdupont-CEP-LVR.csv").read_text() == TX_2024_11


@pytest.mark.parametrize("after_move", [True, False])
def test_main_move_then_categorize(root, tmp_path, monkeypatch, capsys, after_move):
    # Given a download of transactions of October and November 2024, and of no other month
    shutil.rmtree(root / "2024-10")
    shutil.rmtree(root / "2024-11")
    (root / "2024-09").mkdir()
    (root / "2024-09" / "2024-09.jdupont-CEP-LVR.csv").write_text(
        HEADER
        + "2024-09-30,CB BOULANGERIE FACT 300924,-4.2,EUR,expense,unknown,unknown\n"
    )
    shutil.copy(
        Path(__file__).parent / "download" / "12345678_01112024_30112024.csv",
        root.parent / "download",
    )
    claude = fake_claude(tmp_path, stdout=result(structured_output={"changes": []}))
    configure_claude(root, claude, after_move=after_move)
    monkeypatch.setattr(
        sys, "argv", ["finance-toolkit", "--finance-root", str(root), "move"]
    )

    main()

    out = capsys.readouterr().out
    if after_move:
        # Then the transactions of the months moved are categorized after the move
        assert out.index("$$$ Summary $$$") < out.index("$$$ Categorize $$$")
        assert "uncategorized transaction(s) (2024-10 to 2024-11)." in out
        log = json.loads((tmp_path / "claude.log").read_text())
        assert log["argv"][0] == "--print"
    else:
        assert "$$$ Categorize $$$" not in out
        assert not (tmp_path / "claude.log").exists()


def test_categorize_config(root, sample):
    # Default: disabled after `move`
    assert (
        Configurator.load(sample / "finance-tools.yml").categorize_cfg
        == CategorizeConfig()
    )

    with (root / "finance-tools.yml").open("a") as f:
        f.write("\ncategorize:\n  after-move: true\n  command: ~/bin/claude\n")
    cfg = load(root)

    assert cfg.categorize_cfg == CategorizeConfig(
        after_move=True, command=str(Path.home() / "bin" / "claude")
    )
    assert cfg.cfg_path == root / "finance-tools.yml"
