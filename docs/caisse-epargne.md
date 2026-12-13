# Caisse D'Epargne

## Download

To download my operations, click "Gérer" and then "Télécharger les opérations" on the account that you want to perform the operations. The downloaded file is stored using the following format

```
{ACCOUNT}_{START}_{END}.csv
```

where the account is the account number of your account in number, and the start and end dates are
the period of the operations, in a French date format (`DDMMYYYY`), such as
`12345678_01112024_30112024.csv` for the operations of November 2024.

The downloaded CSV file does not contain information related to the account balance. So it needs to be entered into the system manually. See more details on <https://www.aide.caisse-epargne.fr/contents/comment-exporter-mes-operations>.

## Configuration

Declare the account with the company `"Caisse d'Epargne"` in `finance-tools.yml`. Its `id` is the
account number, or only its last digits: a downloaded file belongs to the account when the account
number in the file name ends with the `id`. So two Caisse d'Epargne accounts cannot have the same
`id`.

## File Format

The file uses the French formats:

| Property     | Value                                                         |
|:-------------|:--------------------------------------------------------------|
| Encoding     | ISO-8859-1                                                    |
| Line endings | CRLF                                                          |
| Delimiter    | `;`                                                           |
| Dates        | `DD/MM/YYYY`, e.g. `14/11/2024`                               |
| Amounts      | Decimal comma and explicit sign, e.g. `-45,50` and `+3500,00` |

Columns:

| Column                       | Example                              | Usage                          |
|:-----------------------------|:-------------------------------------|:-------------------------------|
| Date de comptabilisation     | `15/11/2024`                         | Not used (accounting date)     |
| Libelle simplifie            | `SUPERMARCHE`                        | Not used                       |
| Libelle operation            | `CB SUPERMARCHE CENTRAL FACT 141124` | Label                          |
| Reference                    | `REF123456`                          | Not used                       |
| Informations complementaires | `Salaire Novembre-`                  | Not used                       |
| Type operation               | `Carte bancaire`                     | Type, see below                |
| Categorie                    | `Alimentation`                       | Type, see below                |
| Sous categorie               | `Hyper/supermarche`                  | Default category, see below    |
| Debit                        | `-45,50`                             | Amount of an outgoing payment  |
| Credit                       | `+3500,00`                           | Amount of an incoming payment  |
| Date operation               | `14/11/2024`                         | Date                           |
| Date de valeur               | `15/11/2024`                         | Not used                       |
| Pointage operation           | `0`                                  | Not used                       |

A transaction is stored in the file of the month of its operation date, which can be before the
month of the period of the download: e.g. a card payment on 31/10/2024 accounted on 02/11/2024.

## Transaction Type

The type of a transaction is guessed from the export, unless an auto-complete rule matches it:

1. From the category (`Categorie`), when it tells the type:

   | Categorie                      | Type     | Comment                                        |
   |:-------------------------------|:---------|:-----------------------------------------------|
   | `Transaction exclue`           | transfer | Transfers between the accounts of the customer |
   | `Revenus et rentrees d'argent` | income   | E.g. a salary                                  |
   | `Impots et taxes`              | tax      |                                                |

2. Otherwise, from the type of operation (`Type operation`):

   | Type operation                                                                    | Type     |
   |:----------------------------------------------------------------------------------|:---------|
   | `Carte bancaire`, `Cheque`, `Frais bancaires`, `Prelevement`, `Retrait d'especes` | expense  |
   | `Pret`                                                                            | credit   |
   | `Virement recu`                                                                   | transfer |

3. Otherwise, e.g. for an outgoing transfer (`Virement`), which can be an expense such as a rent, as
   well as a transfer to another account: expense for a checking account (`CHQ`), unknown (empty)
   for the other accounts.

## Default Category

The command `categorize` can propose a default category by the sub-category (`Sous categorie`) or
the category (`Categorie`) of the bank, when Claude Code proposes none, e.g. for a label made of
references only. See [Default Category of the Bank](categorize.md#default-category-of-the-bank).
