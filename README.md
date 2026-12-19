 [![Build Status](https://github.com/mincong-h/finance-toolkit/workflows/Actions/badge.svg)](https://github.com/mincong-h/finance-toolkit/actions) [![codecov](https://codecov.io/gh/mincong-h/finance-toolkit/branch/master/graph/badge.svg?token=JK56MPT4BL)](https://codecov.io/gh/mincong-h/finance-toolkit)

# Finance Toolkit

Finance Toolkit is a command line interface (CLI) that helps you to better understand your personal finance situation by collecting
data from different companies. Currently,

* It supports 5 banks (see table below).
* It supports multiple currencies, e.g. EUR (€) and USD ($).
* It supports auto-completion, which completes metadata (type and categories) automatically for you.
* It supports multiple users, ideal for a single person or family.

| Company | Transaction | Balance | Description |
| :---: | :---: | :---: | :--- |
| [BNP Paribas](https://mabanque.bnpparibas) | Supported | Supported | You can download the CSV files from BNP Paribas' website and use Finance Toolkit to integrate the data. |
| [Boursorama](https://www.boursorama.com) | Supported | Supported | You can download the CSV files from Boursorama's website and use Finance Toolkit to integrate the data. |
| [Revolut](https://www.revolut.com) | Supported | Supported | You can download the CSV files from Revolut's website and use Finance Toolkit to integrate the data. |
| [Caisse d'Epargne](https://www.caisse-epargne.fr) | Supported | - | You can download the CSV files from Caisse d'Epargne's website and use Finance Toolkit to integrate the data. However, the CSV files do not contain the balance of your accounts. See [Caisse d'Epargne](docs/caisse-epargne.md). |
| [Fortuneo](https://www.fortuneo.fr) | Supported | - | You can download the CSV files from Fortuneo's website and use Finance Toolkit to integrate the data. However, Fortuneo does not provide an account statement so Finance Toolkit does not know the balance of your accounts. |
| Other | - | Partially supported | Declare your account and enter the balance manually in Finance Toolkit. We use this approach for companies like [October](https://october.eu), [Degiro](https://www.degiro.com), and [E\*Trade](https://us.etrade.com/). |

:warning: Currently Finance Toolkit is still in alpha phase and cannot be used easily. You need to
clone the Git repository build from source to make it work. Please contact _mincong.h \[ at \] gmail.com_
if you want to try.

## Usage

```
$ finance-toolkit --help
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
```

## Install

### Install With Docker

The Docker images are built by CI (GitHub Actions), to use the script with
Docker, you just need to run the commands directly with wrapper script
`docker-finance.sh`:

```sh
# Run Commands, such as:
./bin/docker-finance.sh move
./bin/docker-finance.sh merge
```

### Install Without Docker (Deprecated)

Ensure module `finance-tookit` is ready to be used:

```sh
# clone the project
git clone https://github.com/mincong-h/finance-toolkit.git

# go to project
cd finance-toolkit

# Create a new directory called "venv" as virtual environment
python3 -m venv venv

# Enable virtual environment
source venv/bin/activate

# Install requirements for tests
pip3 install -r requirements-tests.txt

# Install Finance Toolkit and its dependencies (the finance-toolkit executable will be created)
python setup.py install

# Disable virtual environment
deactivate
```

Then run Finance Toolkit with the wrapper script `bin/finance-toolkit.sh`, e.g.
by adding the `bin` directory to your `PATH`. The script always runs the source
code checked out in this repository, so after pulling the latest changes (`git
pull`), the next run uses them without re-installing the package. Only changes
of dependencies (`requirements.txt`) require updating the virtual environment.
To know which version is being run, print the version with its Git commit (hash
and date, in local time):

```
$ finance-toolkit.sh --version
finance-toolkit 1.4.0 (commit c664521, 2026-12-06 13:45:40)
```

Create a new directory for storing your finance data. It's recommended to store
them into a Git repository so that data are versioned and changes can be
reverted in any case. For example, to store finance data in `~/finance-data`,
you need to edit `.bash_profile`, `.bashrc` or similar file to include the
following lines:

```sh
export FINANCE_ROOT="${HOME}/finance-data"
export PYTHONPATH="${HOME}/github/finance-toolkit/"
```

Create a new configuration file for configuring your accounts (do not forget to
update the sample to adapt your needs):

```sh
cp /path/to/finance-toolkit/finance-tools.sample.yml "${FINANCE_ROOT}/finance-tools.yml"
```

Modify the download directory inside the configuration file `finance-tools.yml`:

```yml
# Download Directory
# ------------------
# Download directory is the place where finance files are stored at the first
# place. Usually, this is download directory of your OS or your browser.
#   - macOS: ~/Downloads
#
download-dir: ~/Downloads
```

Download files from your banks or other supported companies. Then collect data
into your finance data directory by performing a `tx-move` command:

```
$ tx move
$$$ Summary $$$
---------------
2 files copied.
---------------
Sources:
- /path/to/download/E1851234.csv
- /path/to/download/HistoriqueOperations_12345_du_14_01_2019_au_14_12_2019.csv
Targets:
- /path/to/finance/2019-04/2019-04.astark-FTN-CHQ.csv
- /path/to/finance/2019-06/2019-06.credit-BNP-P15.csv
- /path/to/finance/2019-12/2019-12.astark-FTN-CHQ.csv
- /path/to/finance/balance.credit-BNP-P15.csv
Finished.
```

To move only the transactions of a given month, use the option `--month` (or
`-m`) with the month in format `YYYY-MM`. The transactions of the other months
are skipped, while the balances and exchange rates are moved for all dates:

```sh
finance-toolkit move --month 2026-11
```

The transactions that no auto-complete rule matches are imported with the category
`unknown/unknown`. To categorize them, the command `categorize` asks a coding agent, Claude Code,
to propose a category for each of them, and you accept it or choose another one. For a recurring
merchant, it also proposes an auto-complete rule, so that its next transactions are categorized at
import: you save the rule, ask Claude Code to update it, or skip it. The command `move` offers to
run `categorize` when it imports uncategorized transactions. See [Categorize](docs/categorize.md).

```sh
finance-toolkit categorize
```

## Categories

The categories of the expenses are declared in the section `categories` of the
configuration file (`finance-tools.yml`). Each category has a name, as
`$mainCategory/$subCategory`, and an optional description (`desc`), on one or
several paragraphs. The description tells what the category contains, to
categorize the transactions, e.g. with the command `categorize`:

```yaml
categories:
  - name: food/restaurant
    desc: |-
      Meals and drinks in restaurants, cafés and bars, including take-away and
      delivery.

      Not the meals at work, see food/work.
  - name: food/work
    desc: Meals at work, e.g. the canteen, or meal vouchers.
```

A category used to be declared as a name only (`- food/restaurant`): this format
is no longer supported. Replace each of them by an object with its name, e.g.
`- name: food/restaurant`, and add its description.

## Currency

Currently, Finance Toolkit supports multiple currencies, such as euro (EUR) and US dollar (USD).
Currency is defined at account level -- each account can only have one single currency. In the
configuration file (`finance-tools.yml`), specify the currency field. For example, for user "Arya
Stark (astark)", her BNP account "Compte de Chèque (CHQ)" in euro should be declared as follows:

```yaml
accounts:
  astark-BNP-CHQ:
    company: BNP
    id: '****1234'
    category: my-category
    currency: EUR
    type: CHQ
    tags: [ ... ]
```

You can find out more world currency symbols here: <https://www.xe.com/en/symbols.php>

## Development

### Local Development

Build a Docker image:

```
bin/docker-build.sh
```

Push a Docker image to the Aliyun Registry (you need to connect to the private
registry):

```
bin/docker-push.sh
```

Run the Docker image built locally with the right command `$cmd`:

```
FTK_DOCKER_MODE=local bin/docker-finance.sh $cmd
```

### Pre-commit Hook

Install pre-commit for day-to-day development. It will ensure a good quality code before commiting anything.

```bash
python -m pip install -U --user pre-commit
pre-commit install
```

### Testing

Run unit tests (at root level of the project directory):

```bash
python -m pytest
```

## Revolut

### Revolut Account Statement Format

File name format:

```
account-statement_{START_DATE}_{END_DATE}_{LANG}_{STATEMENT_ID}.csv
```

It consists of several parameters:
* the start date (format: yyyy-MM-dd)
* the end date (format: yyyy-MM-dd)
* the language tag ([wikipedia](https://en.wikipedia.org/wiki/Language_code)),
  such as "en" for the US dollar account (USD). The value of your first account
  is "undefined-undefined".
* The download statement ID in 6 hexadecimal digits.

Examples:

```sh
# EUR
account-statement_2021-01-01_2022-05-27_undefined-undefined_abc123.csv

# USD
account-statement_2021-01-01_2022-05-27_en_def123.csv
```

Delimiter: `,`

Columns:

| Column         | Type              | Comment                                 |
|:---------------|:------------------|:----------------------------------------|
| Type           | String            | TOPUP, EXCHANGE, TRANSFER, CARD_PAYMENT |
| Product        | String            | Current                                 |
| Started Date   | Date              | Format: `yyyy-MM-dd' 'hh:mm:ss`         |
| Completed Date | Date              | Format: `yyyy-MM-dd' 'hh:mm:ss`         |
| Description    | String            | Description of the statement            |
| Amount         | Float             |                                         |
| Fee            | Fee               |                                         |
| Currency       | String            | USD, EUR, ...                           |
| State          | String            | COMPLETED, PENDING                      |
| Balance        | Optional\[Float\] | Balance of the account or empty         |

### Download CSV File

https://www.revolut.com/en-US/help/my-accounts/managing-my-account/viewing-my-account-statements

Follow the steps below to download CSV files:

* Open web application <https://app.revolut.com/>
* Go to "Accounts" tab
* Click "..." (more) and select "Statement"
* Enter parameters for export:
  - Format: Excel (actually CSV will be sent)
  - Start on: the start month
  - Ending on: the end month
* Click "Get statement" and wait until the generation is complete
* Download the CSV file

Note that:

* You need to do this for each account. Different currency, such as EUR and USD, are considered as
  two different accounts.
* For commodities (such as gold), the account statement is not supported.
