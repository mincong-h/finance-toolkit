"""Test the main() function."""
import os
from pathlib import Path

import pytest
import sys

from finance_toolkit import __version__
from finance_toolkit.__main__ import main
from finance_toolkit.version import version_string

CURRENT_USAGE = """Usage:
  finance-toolkit [options] (cat|categories) [<prefix>]
  finance-toolkit [options] categorize [--month YYYY-MM]
  finance-toolkit [options] convert
  finance-toolkit [options] convert-and-merge
  finance-toolkit [options] merge
  finance-toolkit [options] move [--month YYYY-MM]
  finance-toolkit [options] update-rates
  finance-toolkit --version"""

CURRENT_HELP = f"""\
Finance Toolkit, a command line interface (CLI) that helps you to better understand your personal
finance situation by collecting data from different companies.

{CURRENT_USAGE}

Arguments:
  cat|categories      Print all categories, or categories starting with the given prefix.
  categorize          Categorize the uncategorized transactions one by one with Claude Code, and
                      save the recurring ones as auto-complete rules. See docs/categorize.md.
  move                Import data from $HOME/Downloads directory.
  convert             Convert data from one currency to another based on the exchange rates. The
                      base currency is euro (EUR) and cannot be changed for now.
  merge               Merge staging data.
  convert-and-merge   Running the 'convert' and 'merge' commands sequentially.
  update-rates        Download the latest exchange rates of the watched currencies from the Bank of
                      France. Run it before 'convert'. See docs/exchange-rate.md.

Options:
  --finance-root FOLDER    Folder where the configuration file is stored (default: $HOME/finances).
  -m --month YYYY-MM       Only handle the transactions of the given month, e.g. 2026-11. With
                           'move', balances and exchange rates are moved for all dates.
  -X --debug               Enable debugging logs. Default: false.
  --version                Print the version and the Git commit of the code being run.
"""


def test_no_argument():
    # No arguments, the usage is printed
    with pytest.raises(SystemExit) as exc:
        main()
    assert str(exc.value) == CURRENT_USAGE


@pytest.mark.parametrize("arg", ["-h, --help"])
def test_help(capsys, arg):
    sys.argv[1:] = [arg]
    # docopt will print the help message on STDOUT and exit
    with pytest.raises(SystemExit):
        main()
    captured = capsys.readouterr()
    assert captured.out == CURRENT_HELP


def test_version(capsys, monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "argv", ["finance-toolkit", "--version"])
    # The configuration is not needed to print the version: this folder does not exist
    monkeypatch.setenv("FINANCE_ROOT", str(tmp_path / "missing"))

    main()

    captured = capsys.readouterr()
    assert captured.out == f"{version_string()}\n"
    assert captured.out.startswith(f"finance-toolkit {__version__} (commit ")


def test_invalid_argument():
    # Usage is printed on invalid argument
    sys.argv[1:] = ["unknown"]
    with pytest.raises(SystemExit) as exc:
        main()
    assert str(exc.value) == CURRENT_USAGE


def test_config_path_from_envar_cat_without_prefix(capsys, sample):
    sys.argv[1:] = ["cat"]
    os.environ["FINANCE_ROOT"] = str(sample)
    try:
        main()
    finally:
        os.environ.pop("FINANCE_ROOT")

    captured = capsys.readouterr()
    assert (
        captured.out
        == """food/restaurant
food/supermarket
food/work
gouv/tax
"""
    )


def test_cat_without_prefix(capsys, sample):
    sys.argv[1:] = ["--finance-root", sample, "cat"]
    main()

    captured = capsys.readouterr()
    assert (
        captured.out
        == """food/restaurant
food/supermarket
food/work
gouv/tax
"""
    )


def test_categories_with_known_prefix(capsys, sample):
    sys.argv[1:] = ["--finance-root", sample, "categories", "food"]
    main()

    captured = capsys.readouterr()
    assert (
        captured.out
        == """food/restaurant
food/supermarket
food/work
"""
    )


def test_categories_with_empty_prefix(capsys, sample):
    sys.argv[1:] = ["--finance-root", sample, "categories", ""]
    main()

    captured = capsys.readouterr()
    assert (
        captured.out
        == """food/restaurant
food/supermarket
food/work
gouv/tax
"""
    )


def test_categories_with_unknown_prefix(capsys, sample):
    sys.argv[1:] = ["--finance-root", sample, "categories", "unknown"]
    main()

    captured = capsys.readouterr()
    assert captured.out == ""


def test_categories_in_old_format(sample):
    # Given categories declared as names only, before they had a description
    cfg_path = sample / "finance-tools.yml"
    text = cfg_path.read_text()
    start = text.index("categories:\n")
    end = text.index("# Categories to rename", start)
    cfg_path.write_text(text[:start] + "categories:\n  - food/restaurant\n\n" + text[end:])

    sys.argv[1:] = ["--finance-root", str(sample), "categories"]
    with pytest.raises(SystemExit) as exc:
        main()

    assert exc.value.code == (
        f"Invalid configuration {cfg_path}: Invalid category 'food/restaurant': expected an"
        " object with a name and a description, e.g. {name: food/restaurant, desc: Meals in"
        " restaurants.} See finance-tools.sample.yml."
    )


def test_merge(tmpdir, capsys):
    d = Path(tmpdir.strpath)
    root_dir = d / "finance"
    download_dir = d / "download"

    root_dir.mkdir()
    download_dir.mkdir()

    # Given configuration
    with (root_dir / "finance-tools.yml").open("w") as f:
        # language=yml
        f.write(
            f"""\
accounts:
  userA-BNP-CHQ:
    company: BNP
    type: CHQ
    id: '****0001'
  userB-BRS-CHQ:
    company: Boursorama
    type: CHQ
    id: '****0002'

categories:
  - name: food/restaurant
    desc: Meals in restaurants.

categories_to_rename:
  tax/income-tax: gouv/tax
  tax/property-tax: gouv/tax

auto-complete:

download-dir: {download_dir}

exchange-rate:
  watched-currencies:
    - USD
    - CNY
"""
        )

    # And two staging files to be merged
    (root_dir / "2019-08").mkdir()
    tx_bnp = root_dir / "2019-08" / "2019-08.userA-BNP-CHQ.csv"
    tx_brs = root_dir / "2019-08" / "2019-08.userB-BRS-CHQ.csv"
    tx_bnp.write_text(
        """\
Date,Label,Amount,Type,MainCategory,SubCategory,IsRegular
2019-08-01,myLabel,-10.0,expense,food,restaurant,False
"""
    )
    tx_brs.write_text(
        """\
Date,Label,Amount,Type,MainCategory,SubCategory
2019-08-02,myLabel,-11.0,transfer,,
"""
    )

    # When performing `merge` command to merge these files
    sys.argv[1:] = ["--finance-root", str(root_dir), "merge"]
    main()

    # Then the files are merged correctly
    tx_merged = root_dir / "total.csv"
    assert (
        tx_merged.read_text()
        == """\
Date,Month,Account,Label,Amount,Type,MainCategory,SubCategory
2019-08-01,2019-08,userA-BNP-CHQ,myLabel,-10.0,expense,food,restaurant
2019-08-02,2019-08,userB-BRS-CHQ,myLabel,-11.0,transfer,,
"""
    )
    # And a summary is printed to standard output (stdout)
    captured = capsys.readouterr()
    assert (
        captured.out
        == """\
Merge done
"""
    )
    assert captured.err == ""


def given_downloaded_files(tmpdir):
    """Create a finance folder and a download folder containing files of BNP and Fortuneo.

    :return: the finance folder (root) and the download folder
    """
    d = Path(tmpdir.strpath)
    root_dir = d / "finance"
    download_dir = d / "download"

    root_dir.mkdir()
    download_dir.mkdir()

    # Given configuration
    with (root_dir / "finance-tools.yml").open("w") as f:
        # language=yml
        f.write(
            f"""\
accounts:
  credit-BNP-P15:
    company: BNP
    type: CDI  # credit
    id: '****1234'
  astark-FTN-CHQ:
    company: Fortuneo
    type: CHQ
    id: '12345'
    label: Arya Stark - Fortuneo (Compte de Chèque)

categories:

categories_to_rename:

auto-complete:

download-dir: {download_dir}

exchange-rate:
  watched-currencies:
    - USD
    - CNY
"""
        )

    # And a CSV file downloaded from BNP website
    csv = download_dir / "E1851234.csv"
    csv.write_text(
        """\
Crédit immobilier;Crédit immobilier;****1234;03/07/2019;;-123 456,78
05/06/2019;;; AMORTISSEMENT PRET 1234;67,97
""",
        encoding="ISO-8859-1",
    )
    download_fortuneo = (
        download_dir / "HistoriqueOperations_12345_du_14_01_2019_au_14_12_2019.csv"
    )
    download_fortuneo.write_text(
        """\
Date opération;Date valeur;libellé;Débit;Crédit;
13/12/2019;13/12/2019;CARTE 12/12 FNAC METZ;-6,4;
13/12/2019;13/12/2019;CARTE 12/12 BRIOCHE DOREE METZ;-10,9;
13/12/2019;13/12/2019;CARTE 12/12 AMAZON EU SARL PAYLI2090401/;-45,59;
12/12/2019;12/12/2019;CARTE 11/12 LECLERC MARLY;-15,75;
30/04/2019;30/04/2019;VIR MALAKOFF MEDERIC PREVOYANCE;; 45;
"""
    )
    return root_dir, download_dir


def test_move(tmpdir, capsys):
    root_dir, download_dir = given_downloaded_files(tmpdir)
    csv = download_dir / "E1851234.csv"
    download_fortuneo = (
        download_dir / "HistoriqueOperations_12345_du_14_01_2019_au_14_12_2019.csv"
    )

    # When performing `move` command to copy the file into finance root
    sys.argv[1:] = ["--finance-root", str(root_dir), "move"]
    main()

    # Then the data is copied
    assert (root_dir / "2019-06" / "2019-06.credit-BNP-P15.csv").exists()
    assert (root_dir / "2019-04" / "2019-04.astark-FTN-CHQ.csv").exists()
    assert (root_dir / "2019-12" / "2019-12.astark-FTN-CHQ.csv").exists()
    assert (root_dir / "balance.credit-BNP-P15.EUR.csv").exists()
    assert csv.exists()
    assert download_fortuneo.exists()
    # And a summary is printed to standard output (stdout)
    captured = capsys.readouterr()
    assert (
        captured.out
        == f"""\
$$$ Summary $$$
---------------
2 files done (action: copy).
---------------
Sources:
- {tmpdir.strpath}/download/E1851234.csv
- {tmpdir.strpath}/download/HistoriqueOperations_12345_du_14_01_2019_au_14_12_2019.csv
Targets:
- {tmpdir.strpath}/finance/2019-04/2019-04.astark-FTN-CHQ.csv
- {tmpdir.strpath}/finance/2019-06/2019-06.credit-BNP-P15.csv
- {tmpdir.strpath}/finance/2019-12/2019-12.astark-FTN-CHQ.csv
- {tmpdir.strpath}/finance/balance.credit-BNP-P15.EUR.csv
Finished.
"""
    )
    assert captured.err == ""


@pytest.mark.parametrize("option", ["-m", "--month"])
def test_move_with_month(tmpdir, capsys, option):
    root_dir, download_dir = given_downloaded_files(tmpdir)

    # When performing `move` command for the transactions of December 2019 only
    sys.argv[1:] = ["--finance-root", str(root_dir), "move", option, "2019-12"]
    main()

    # Then only the transactions of this month are copied
    tx = (root_dir / "2019-12" / "2019-12.astark-FTN-CHQ.csv").read_text().splitlines()
    assert [line.split(",")[0] for line in tx] == [
        "Date",
        "2019-12-12",
        "2019-12-13",
        "2019-12-13",
        "2019-12-13",
    ]
    assert not (root_dir / "2019-04").exists()
    assert not (root_dir / "2019-06").exists()
    # And the balances are copied regardless of the month
    assert (root_dir / "balance.credit-BNP-P15.EUR.csv").exists()
    # And a summary is printed to standard output (stdout)
    captured = capsys.readouterr()
    assert (
        captured.out
        == f"""\
$$$ Summary $$$
---------------
2 files done (action: copy).
---------------
Sources:
- {tmpdir.strpath}/download/E1851234.csv
- {tmpdir.strpath}/download/HistoriqueOperations_12345_du_14_01_2019_au_14_12_2019.csv
Targets:
- {tmpdir.strpath}/finance/2019-12/2019-12.astark-FTN-CHQ.csv
- {tmpdir.strpath}/finance/balance.credit-BNP-P15.EUR.csv
Finished.
"""
    )
    assert captured.err == ""


def test_move_with_month_without_transactions(tmpdir):
    root_dir, download_dir = given_downloaded_files(tmpdir)

    # When performing `move` command for a month without any transaction
    sys.argv[1:] = ["--finance-root", str(root_dir), "move", "--month", "2020-01"]
    main()

    # Then no transaction is copied, and no folder is created for the month
    assert sorted(p.name for p in root_dir.iterdir()) == [
        "balance.credit-BNP-P15.EUR.csv",
        "finance-tools.yml",
    ]


@pytest.mark.parametrize(
    "month", ["2019-13", "2019-00", "2019-1", "201912", "12-2019", "2019-12-01", ""]
)
def test_move_with_invalid_month(tmpdir, month):
    root_dir, download_dir = given_downloaded_files(tmpdir)

    # When performing `move` command with a month not in format YYYY-MM
    sys.argv[1:] = ["--finance-root", str(root_dir), "move", "--month", month]
    with pytest.raises(SystemExit) as exc:
        main()

    # Then the command fails with an error message
    assert (
        str(exc.value)
        == f"Invalid month {month!r}: expected format YYYY-MM, e.g. 2026-11."
    )
    # And nothing is copied
    assert [p.name for p in root_dir.iterdir()] == ["finance-tools.yml"]


@pytest.mark.parametrize("command", ["cat", "convert", "convert-and-merge", "merge"])
def test_month_is_only_for_move_and_categorize(sample, command):
    # The option --month is not supported by the other commands: the usage is printed
    sys.argv[1:] = ["--finance-root", str(sample), command, "--month", "2019-12"]
    with pytest.raises(SystemExit) as exc:
        main()
    assert str(exc.value) == CURRENT_USAGE
