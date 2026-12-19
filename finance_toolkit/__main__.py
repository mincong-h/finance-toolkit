"""\
Finance Toolkit, a command line interface (CLI) that helps you to better understand your personal
finance situation by collecting data from different companies.

Usage:
  finance-toolkit [options] (cat|categories) [<prefix>]
  finance-toolkit [options] categorize [--month YYYY-MM]
  finance-toolkit [options] convert
  finance-toolkit [options] convert-and-merge
  finance-toolkit [options] merge
  finance-toolkit [options] move [--month YYYY-MM]
  finance-toolkit [options] update-rates
  finance-toolkit --version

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

import os
import re
import sys
from pathlib import Path

from docopt import docopt

from .agent import AgentError
from .categorize import CategorizeError, categorize
from .tx import Configurator, merge, move, convert, update_rates
from .version import version_string
from .webstat import WebstatError

import logging

MONTH_PATTERN = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])")


def main():
    args = docopt(__doc__)

    if args["--version"]:
        # Handled before loading the configuration, which is not needed here.
        print(version_string())
        return

    # Validated before loading the configuration, to fail fast on a typo.
    month = args["--month"]
    if month is not None and not MONTH_PATTERN.fullmatch(month):
        sys.exit(f"Invalid month {month!r}: expected format YYYY-MM, e.g. 2026-11.")

    if args["--debug"]:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.INFO)

    home = Path.home()
    logging.debug(f"args={args}")
    logging.debug(f"home={home}")

    # Handle the finance folder
    finance_root = args["--finance-root"]
    if not finance_root:
        env = os.getenv("FINANCE_ROOT")
        logging.debug(
            f"User did not provide argument '--finance-root', check environment variable: FINANCE_ROOT={env}"  # noqa
        )
        if env:
            root = Path(env).expanduser()
        else:
            # Use the $HOME/finances folder by default
            root = home / "finances"
    else:
        logging.debug(f"User provided argument '--finance-root'")
        root = Path(finance_root).expanduser()

    logging.debug(f"finance-root={finance_root}")

    cfg_path = root / "finance-tools.yml"
    try:
        cfg = Configurator.load(cfg_path)
    except ValueError as e:
        sys.exit(f"Invalid configuration {cfg_path}: {e}")

    try:
        run(args, cfg, month)
    except (AgentError, CategorizeError) as e:
        sys.exit(f"Failed to categorize the transactions: {e}")
    except WebstatError as e:
        sys.exit(f"Failed to update the exchange rates: {e}")


def run(args, cfg, month):
    if args["cat"] or args["categories"]:
        prefix = args["<prefix>"] or ""
        for c in cfg.categories(lambda s: s.startswith(prefix)):
            print(c)
    elif args["categorize"]:
        categorize(cfg, None if month is None else {month})
    elif args["merge"]:
        merge(cfg)
    elif args["move"]:
        move(cfg, month)
    elif args["convert"]:
        convert(cfg)
    elif args["update-rates"]:
        update_rates(cfg)
    elif args["cm"] or args["convert-and-merge"]:
        convert(cfg)
        merge(cfg)


if __name__ == "__main__":
    main()
