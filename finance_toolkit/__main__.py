"""\
Finance Toolkit, a command line interface (CLI) that helps you to better understand your personal
finance situation by collecting data from different companies.

Usage:
  finance-toolkit [options] (cat|categories) [<prefix>]
  finance-toolkit [options] categorize [--month YYYY-MM] [--dry-run]
  finance-toolkit [options] convert
  finance-toolkit [options] convert-and-merge
  finance-toolkit [options] merge
  finance-toolkit [options] move [--month YYYY-MM]
  finance-toolkit --version

Arguments:
  cat|categories      Print all categories, or categories starting with the given prefix.
  categorize          Categorize the uncategorized transactions: improve the auto-complete rules
                      with Claude Code, then apply them. See docs/categorize.md.
  move                Import data from $HOME/Downloads directory.
  convert             Convert data from one currency to another based on the exchange rates. The
                      base currency is euro (EUR) and cannot be changed for now.
  merge               Merge staging data.
  convert-and-merge   Running the 'convert' and 'merge' commands sequentially.

Options:
  --finance-root FOLDER    Folder where the configuration file is stored (default: $HOME/finances).
  -m --month YYYY-MM       Only handle the transactions of the given month, e.g. 2026-11. With
                           'move', balances and exchange rates are moved for all dates.
  -n --dry-run             With 'categorize', print the changes of the rules without applying them.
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
from .tx import Configurator, merge, move, convert
from .version import version_string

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

    if "--debug" in args:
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
    cfg = Configurator.load(cfg_path)

    try:
        run(args, cfg, month)
    except (AgentError, CategorizeError) as e:
        sys.exit(f"Failed to categorize the transactions: {e}")


def run(args, cfg, month):
    if args["cat"] or args["categories"]:
        prefix = args["<prefix>"] or ""
        for c in cfg.categories(lambda s: s.startswith(prefix)):
            print(c)
    elif args["categorize"]:
        categorize(cfg, None if month is None else {month}, dry_run=args["--dry-run"])
    elif args["merge"]:
        merge(cfg)
    elif args["move"]:
        move(cfg, month)
    elif args["convert"]:
        convert(cfg)
    elif args["cm"] or args["convert-and-merge"]:
        convert(cfg)
        merge(cfg)


if __name__ == "__main__":
    main()
