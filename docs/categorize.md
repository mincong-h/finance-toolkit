# Categorize

The command `categorize` helps you categorize the uncategorized transactions, i.e. those of
category `unknown/unknown` in the monthly files, one at a time. For each of them, a coding agent,
[Claude Code](https://code.claude.com/docs), proposes a change of the auto-complete rules of
`finance-tools.yml`, and you accept it or not. An accepted change is saved at once.

The rules often miss transactions when a bank changes the label of a merchant, e.g. after paying
with another card or another bank: `STREAMPLUS` becomes `STREAMPL`, `STREAMP` or `Streamplus`. The
agent links such labels to the existing rules and to the transactions already categorized, and
proposes to update the expression of a rule, or to add a rule.

```sh
# Categorize the uncategorized transactions of all months
finance-toolkit categorize

# Only those of November 2026
finance-toolkit categorize --month 2026-11
```

## Review

The command shows each uncategorized transaction, the change proposed for it, and all the
uncategorized transactions that the change categorizes:

```text
---------------
Uncategorized transaction (3 left):
  2026-11-05  jdupont-BRS-CHQ  CB BIGSTORE*STREAMPL FACT 051126  -12.99
Asking Claude Code (shared: 2 uncategorized transaction(s), 1 categorized label(s), 1 rule(s))...
Proposal:
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Type:        expense
  Category:    leisure/streaming
  Reason:      The label is a truncated Streamplus subscription, like 'CB STREAMPLUS FAMILY
               FACT 051026' in history.csv, categorized by rule 2.
  Categorizes 2 transaction(s):
    2026-11-05  jdupont-BRS-CHQ  CB BIGSTORE*STREAMPL FACT 051126  -12.99
    2026-11-20  jdupont-BRS-CHQ  CB Streamplus Family FACT 201126  -12.99
Apply this change? [y]es, [n]o, [q]uit: y
Saved: rule 2 updated, 2 transaction(s) categorized.
```

- `y` (yes): the change is written into `finance-tools.yml`, and the transactions are categorized
  in the monthly files.
- `n` (no): nothing is changed, and the transactions of the proposal are not proposed again until
  the next run.
- `q` (quit): the command stops. The changes accepted before are kept.

At the end, the command prints the statistics of the review. If it stopped before the end, e.g.
when you quit, press Ctrl+C, or Claude Code fails, it also prints the command to continue:

```text
Stopped.
---------------
Rules added: 2 (rules 15, 16).
Rules updated: 1 (rule 4).
Categorized 6 transaction(s):
- /home/jdupont/finances/2026-11/2026-11.jdupont-BRS-CHQ.csv: 6
Uncategorized transaction(s) left: 9.
Not reviewed: 7 transaction(s). To continue, run:

    finance-toolkit categorize --month 2026-11

Run the command 'merge' to update total.csv.
Finished.
```

The action is `update rule N` for a new expression of the rule number N, keeping its type and
category, or `add rule N` for a new rule, appended at the end of `auto-complete`. A new rule gets
the reason of the agent as description (`desc`), on several lines if needed, so you can later
understand why it exists. An update can also change the description of the rule, when the new
expression makes it incomplete, e.g. to mention another spelling of the merchant: the proposal
then shows the new description, and the one it replaces. As a description does not fit in a
one-line rule `{ ... }`, a rule with a description is written in block style:

```yaml
auto-complete:
  - { type: expense, cat: leisure/streaming, expr: '(?i).*STREAMPL.*' }
  - type: expense
    cat: food/restaurant
    expr: '.*LA BONNE PIZZA.*'
    desc: |-
      La Bonne Pizza is a pizzeria, categorized by hand as a restaurant in October:
      'CB LA BONNE PIZZA FACT 121026'.
```

At the end, run the command `merge` to update `total.csv`.

## Without Proposal

When the agent finds no change with confidence, it says why, and gives the categories that the
transaction could have, if any, e.g. for a merchant fitting several categories. You can then choose
the category yourself, give more information about the transaction, or skip it:

```text
---------------
Uncategorized transaction (2 left):
  2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
Asking Claude Code (shared: 1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s))...
No proposal:
  Reason:      Traiteur du Parc is a caterer, selling dishes to take away: a restaurant
               (food/restaurant), or a food shop (food/supermarket)?
Choose the category (c) yourself, give more information (i), skip (s) or quit (q)? [c/i/S/q]: c
Categories proposed by Claude Code:
  1. food/restaurant
     Meals and drinks in restaurants, cafés and bars, including take-away and
     delivery. Not the bakeries, see food/supermarket.
  2. food/supermarket
     Groceries in supermarkets, local shops, bakeries and markets.
Category [1-2, a name, ? to list them, Enter to go back]: 2
Why this category? (shared with Claude Code, for the description of the rule): dishes for our dinners at home, like groceries
Asking Claude Code again, with your answer (shared: 1 uncategorized transaction(s), 0 categorized label(s), 0 rule(s))...
Proposal:
  Action:      add rule 17
  Expression:  '.*TRAITEUR DU PARC.*'
  Type:        expense
  Category:    food/supermarket
  Description: Traiteur du Parc is a caterer. Its dishes are for the dinners at home, so they
               are groceries rather than meals out.
  Categorizes 1 transaction(s):
    2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
Apply this change? [y]es, [n]o, [q]uit: y
Saved: rule 17 added, 1 transaction(s) categorized.
```

- `c` (choose): the command lists the categories proposed by the agent, with their descriptions.
  Type the number of one of them, or the name of any category of `finance-tools.yml` (`?` lists
  them all), then explain your choice in a few words. The agent proposes a change giving this
  category, and writes the description of the rule from your explanation, merged with what it
  knows of the merchant, and with the description of the rule when it updates one. A change
  giving another category is rejected.
- `i` (information): tell what the transaction is, e.g. `a refund of a dinner by a friend`. The
  agent proposes a change again, with this information, or none.
- `s` (skip), or Enter: the transaction is not proposed again until the next run.
- `q` (quit), or the end of the input: the command stops.

You can answer again after the next answer of the agent, e.g. give more information after
choosing the category: the agent gets all your answers for the transaction.

## After `move`

When the command `move` imports uncategorized transactions, it asks whether to categorize them
now. Answer `n` or press Enter to postpone it, e.g. when you have no time for the review:

```text
---------------
3 uncategorized transaction(s) (2026-11).
Categorize them now with Claude Code, reviewing each change? [y/N]: n
Postponed. To categorize them later, run: finance-toolkit categorize --month 2026-11
```

It does not ask if Claude Code is not found, nor if the input is not a terminal, e.g. in a
script: it then only prints the command to run.

## How It Works

1. The command collects the uncategorized transactions of the monthly files. Those that a rule
   matches, e.g. a rule added by hand since their import, are categorized without the agent.
2. For each other transaction, the agent gets only the data similar to it, see
   [Privacy](#privacy), in a temporary directory that it can only read:
   - `uncategorized.csv`: the transaction, and the similar uncategorized ones, with the details
     given by the bank in the files of the download directory, if any (e.g. the category of the
     bank, or a simplified label of the merchant).
   - `history.csv`: the similar labels of categorized transactions, with their type, category,
     number of transactions, and the rule categorizing them, if any.
   - `rules.csv`: the similar rules, with their descriptions.
   - `categories.csv`: the categories, with their descriptions, see [Categories](#categories).

   It proposes one change, or none. It cannot run commands, edit files, or access the web.
3. The command checks the change against all the transactions, and rejects it if it:
   - changes the category of a transaction: the one given by the rule matching it, even if the
     transaction is still uncategorized, or the one given by hand,
   - categorizes no uncategorized transaction,
   - matches any label, e.g. `.*` or `.+`,
   - uses an unknown category or type, or an invalid regular expression.

   The agent can then propose another change, once.
4. You review the change, and the transactions that it categorizes. Without a valid proposal,
   you can choose the category, or give more information: the agent then proposes a change
   again, see [Without Proposal](#without-proposal).
5. An accepted change is written into `finance-tools.yml`, keeping the formatting and the comments
   of the file, and the transactions are categorized in the monthly files. The other transactions
   are not changed.

To review or revert the changes later, keep your finance folder in a Git repository.

## Categories

The agent chooses the category of a merchant from the descriptions of the categories, declared in
`finance-tools.yml`. Without a description, it knows only the name of a category, and cannot
choose between similar ones, e.g. whether a bakery is a restaurant or a food shop: it then
proposes no change. Describe what each category contains, and what it does not:

```yaml
categories:
  - name: food/restaurant
    desc: |-
      Meals and drinks in restaurants, cafés and bars, including take-away and delivery.

      Not the bakeries, see food/supermarket.
  - name: food/supermarket
    desc: Groceries in supermarkets, local shops, bakeries and markets.
```

## Setup

Install [Claude Code](https://code.claude.com/docs) and log in, so that the command `claude` is
available. The command runs it in print mode (`claude --print`): each proposal takes a few
seconds to a minute.

To set the path of Claude Code, add the following section to `finance-tools.yml`:

```yaml
categorize:
  # The executable of Claude Code. Default: claude.
  command: /usr/local/bin/claude
```

## Privacy

The command shares the files listed above with Claude Code, and so with its model provider. As
your transactions are personal data, it shares only the data similar to the transaction to
categorize, selected beforehand:

- Two labels, or a label and the expression of a rule, are similar when they share a word, in any
  case and without accents. A word can be truncated, from 4 letters: `STREAMPL` and `Streamplus`
  are similar to `STREAMPLUS`.
- Words that do not identify a merchant are ignored: the types of operation (`CB`, `PRLV`, `VIR`,
  ...), the fields of the SEPA labels (`ECH`, `MDT`, ...), legal forms, months, numbers such as
  dates and references, and the words found in more than 5% of the labels (and in 50 at least),
  e.g. a city.
- For each transaction, it shares at most 10 similar uncategorized transactions, 15 similar
  labels of categorized transactions, 3 per rule or category, the rarest words first, and 10
  rules. The command prints the number of each, e.g. `Asking Claude Code (shared: 2 uncategorized
  transaction(s), 6 categorized label(s), 1 rule(s))...`.
- It shares the dates, labels and amounts of the uncategorized transactions, and the details of
  the downloaded files; the labels, types, categories and numbers of transactions of the
  categorized ones; and all the categories, with their descriptions. It does not share the
  accounts.
- When you choose a category or give more information, it shares what you type, with the same
  files.

Every change is still checked against all the transactions, shared or not. When a change is
rejected, the agent gets the reason, with one of the labels whose category the change alters.
