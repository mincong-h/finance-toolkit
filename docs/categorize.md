# Categorize

The command `categorize` helps you categorize the uncategorized transactions, i.e. those of
category `unknown/unknown` in the monthly files, one at a time. For each of them, a coding agent,
[Claude Code](https://code.claude.com/docs), proposes a type and a category, and you accept them
or choose another category. The transaction is categorized in the monthly files at once.

Many expenses come back again and again: a subscription, a shop, a supplier. For those, the agent
also proposes an auto-complete rule of `finance-tools.yml`, so that the next transactions of the
merchant are categorized when the command `move` imports them. You save the rule, ask the agent to
update it, or skip it. The rules often miss transactions when a bank changes the label of a
merchant, e.g. after paying with another card or another bank: `STREAMPLUS` becomes `STREAMPL`,
`STREAMP` or `Streamplus`. The agent then proposes to update the expression of the existing rule.

```sh
# Categorize the uncategorized transactions of all months
finance-toolkit categorize

# Only those of November 2026
finance-toolkit categorize --month 2026-11
```

## Review

The command shows each uncategorized transaction, and the categorization proposed for it, with
the transactions of the same label that it categorizes. Once you accept it, the command shows the
rule proposed for the next transactions, if any, with all the uncategorized transactions that the
rule categorizes:

```text
---------------
Uncategorized transaction (3 left):
  2026-11-05  jdupont-BRS-CHQ  CB BIGSTORE*STREAMPL FACT 051126  -12.99
Asking Claude Code (shared: 2 uncategorized transaction(s), 1 categorized label(s), 1 rule(s))...
Categorization:
  Type:        expense
  Category:    leisure/streaming
  Reason:      The label is a truncated Streamplus subscription, like 'CB STREAMPLUS FAMILY
               FACT 051026' in history.csv, categorized by rule 2.
  Categorizes 1 transaction(s):
    2026-11-05  jdupont-BRS-CHQ  CB BIGSTORE*STREAMPL FACT 051126  -12.99
Accept the category (y), choose another category (c), give more information (i), skip (s) or quit (q)? [Y/c/i/s/q]:
Rule, for the next transactions:
  Action:      update rule 2
  Expression:  '.*STREAMPLUS.*' -> '(?i).*STREAMPL.*'
  Categorizes 2 transaction(s):
    2026-11-05  jdupont-BRS-CHQ  CB BIGSTORE*STREAMPL FACT 051126  -12.99
    2026-11-20  jdupont-BRS-CHQ  CB Streamplus Family FACT 201126  -12.99
Save the rule into the auto-complete (y), update it (u), or not (n)? [Y/u/n]:
Saved: rule 2 updated, 2 transaction(s) categorized.
```

In a terminal, colors tell apart the names of the fields (blue), their values (green), the
messages and the questions of the command (cyan), and what you can type, e.g. `(y)` or `[Y/u/n]`
(magenta). They are the basic colors of the terminal, so its theme gives their shades. Set the
environment variable `NO_COLOR` to disable them, see [no-color.org](https://no-color.org).

First, the categorization:

- `y` (yes), or Enter: accept the type and the category.
- `c` (choose): choose another category, see [Your Category](#your-category).
- `i` (information): tell what the transaction is, e.g. `a refund of a dinner by a friend`. The
  agent proposes a categorization again, with this information.
- `s` (skip): the transaction is not proposed again until the next run.
- `q` (quit), or the end of the input: the command stops. The transactions categorized before
  are kept.

Then, the rule:

- `y` (yes), or Enter: the rule is written into `finance-tools.yml`, and the transactions that it
  matches are categorized in the monthly files.
- `u` (update): tell how to change the rule, in your own words, e.g. `only this shop, not the
  whole chain`, or `mention the other spelling in the description`. The agent proposes the rule
  again, and you review it again, until you are satisfied. It can also give up the rule, e.g.
  when you ask for none.
- `n` (no), or the end of the input: no rule. Only the transactions of the same label are
  categorized, in the months reviewed. The next transactions of the merchant will be uncategorized
  again.

The agent proposes no rule for a transaction that does not recur, e.g. a transfer between people,
a cash withdrawal, or a label made of references only: the transactions of its label are then
categorized at once.

```text
Categorization:
  Type:        transfer
  Category:    /
  Reason:      A refund of Jean Dupont: a transfer between people, without category.
  Categorizes 1 transaction(s):
    2026-11-28  jdupont-BRS-CHQ  VIR SEPA JEAN DUPONT, REMBOURSEMENT  25.0
Accept the category (y), choose another category (c), give more information (i), skip (s) or quit (q)? [Y/c/i/s/q]:
Saved: 1 transaction(s) categorized, without rule.
```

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

At the end, run the command `merge` to update `total.csv`.

## Rules

The action of a rule is `update rule N` for a new expression of the rule number N, keeping its type
and category, or `add rule N` for a new rule, appended at the end of `auto-complete`. A new rule
gets a description (`desc`), on several lines if needed, so you can later understand why it
exists. An update can also change the description of the rule, when the new expression makes it
incomplete, e.g. to mention another spelling of the merchant: the rule then shows the new
description, and the one it replaces. As a description does not fit in a one-line rule `{ ... }`,
a rule with a description is written in block style:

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

To change a rule, answer `u` with what to change:

```text
Rule, for the next transactions:
  Action:      add rule 17
  Expression:  '.*TRAITEUR.*'
  Description: A caterer, selling dishes for the dinners at home: groceries rather than meals
               out.
  Categorizes 2 transaction(s):
    2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
    2026-11-16  jdupont-BRS-CHQ  CB TRAITEUR ASIE FACT 161126  -12.4
Save the rule into the auto-complete (y), update it (u), or not (n)? [Y/u/n]: u
How to update the rule? (shared with Claude Code): only Traiteur du Parc, the other one is a restaurant
Asking Claude Code to update the rule...
Rule, for the next transactions:
  Action:      add rule 17
  Expression:  '.*TRAITEUR DU PARC.*'
  Description: Traiteur du Parc is a caterer, selling dishes for the dinners at home: groceries
               rather than meals out.
  Categorizes 1 transaction(s):
    2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
Save the rule into the auto-complete (y), update it (u), or not (n)? [Y/u/n]:
Saved: rule 17 added, 1 transaction(s) categorized.
```

## Your Category

When the agent cannot categorize a transaction with confidence, it says why, and gives the
categories that the transaction could have, if any, e.g. for a merchant fitting several
categories. You can then choose the category yourself, give more information about the
transaction, or skip it (`s`, or Enter). You can also choose another category than the one
proposed (`c`):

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
Categorization:
  Type:        expense
  Category:    food/supermarket
  Reason:      Traiteur du Parc is a caterer. Its dishes are for the dinners at home, so they
               are groceries rather than meals out.
  Categorizes 1 transaction(s):
    2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
Rule, for the next transactions:
  Action:      add rule 17
  Expression:  '.*TRAITEUR DU PARC.*'
  Description: Traiteur du Parc is a caterer. Its dishes are for the dinners at home, so they
               are groceries rather than meals out.
  Categorizes 1 transaction(s):
    2026-11-08  jdupont-BRS-CHQ  CB TRAITEUR DU PARC FACT 081126  -18.6
Save the rule into the auto-complete (y), update it (u), or not (n)? [Y/u/n]:
Saved: rule 17 added, 1 transaction(s) categorized.
```

The command lists the categories proposed by the agent, with their descriptions. Type the number
of one of them, or the name of any category of `finance-tools.yml` (`?` lists them all), then
explain your choice in a few words. The agent categorizes the transaction with this category, so
you do not have to accept it again, and writes the description of the rule from your explanation,
merged with what it knows of the merchant, and with the description of the rule when it updates
one. A categorization giving another category is rejected.

You can answer again after the next answer of the agent, e.g. give more information after
choosing the category: the agent gets all your answers for the transaction.

## Default Category of the Bank

Some labels name no merchant, e.g. `CB P0042 FACT 140326`, made of references only: the agent
then proposes no category. Yet some banks give their own category in the downloaded file, e.g.
the sub-category `Restauration rapide` (fast food) of Caisse d'Epargne. You can give a default
category to each category of the bank in `finance-tools.yml`:

```yaml
categorize:
  # The default category of a transaction, by bank, then by the category given by the bank.
  bank-categories:
    caisse-epargne:
      Restauration rapide: food/restaurant
      Hyper/supermarche: food/supermarket
```

When the agent proposes no valid categorization, the command proposes the default category
instead, without rule. Accept it, or choose another category: the default category is the first
of the candidates.

```text
No proposal:
  Reason:      The label "CB P0042 FACT 140326" names no merchant, and the simplified label
               "P0042" is only a reference.
Default categorization:
  Type:        expense
  Category:    food/restaurant
  Reason:      Default category of the bank's category 'Restauration rapide', see
               categorize.bank-categories in finance-tools.yml.
  Categorizes 1 transaction(s):
    2026-03-14  jdupont-CEP-LVR  CB P0042 FACT 140326  -9.9
Accept the category (y), choose another category (c), give more information (i), skip (s) or quit (q)? [Y/c/i/s/q]:
Saved: 1 transaction(s) categorized, without rule.
```

- The banks are given by their key, in lower case letters and dashes: `caisse-epargne` for
  Caisse d'Epargne.
- The keys of a bank are its categories, the most specific first: for Caisse d'Epargne, the
  sub-category (`Sous categorie`), then the category (`Categorie`), e.g. `Alimentation`. The
  values are categories of `finance-tools.yml`.
- The type is the one of the transaction, or `expense` if it has none.
- The categories of the bank come from the downloaded files still in the download directory.
- No default category replaces a categorization proposed by the agent, nor the category that you
  choose.
- Only Caisse d'Epargne gives its categories for now.

## After `move`

When the command `move` imports uncategorized transactions, it asks whether to categorize them
now. Answer `n` or press Enter to postpone it, e.g. when you have no time for the review:

```text
---------------
3 uncategorized transaction(s) (2026-11).
Categorize them now with Claude Code, reviewing each one? [y/N]: n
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

   It proposes a type and a category, and a rule if the merchant recurs, or nothing. It cannot
   run commands, edit files, or access the web.
3. The command checks the categorization, and rejects it if it uses an unknown category or type,
   if it is an expense without category, or if its category is not the one you chose. The agent
   can then propose another categorization, once.
4. You review the categorization, see [Review](#review). Without a valid one, you can choose the
   category, or give more information: the agent then proposes a categorization again, see
   [Your Category](#your-category).
5. The command checks the rule against all the transactions, and rejects it if it:
   - does not match the transaction, or does not give it the type and the category accepted,
   - changes the category of a transaction: the one given by the rule matching it, even if the
     transaction is still uncategorized, or the one given by hand, including without rule in
     this review,
   - categorizes no uncategorized transaction,
   - matches any label, e.g. `.*` or `.+`,
   - uses an invalid regular expression.

   The agent then gets the reason, and can propose another rule, once. Otherwise, there is no
   rule.
6. You review the rule: save it, update it, or not, see [Rules](#rules). A rule saved is written
   into `finance-tools.yml`, keeping the formatting and the comments of the file.
7. The transactions are categorized in the monthly files: those of the same label, or those that
   the rule matches. The other transactions are not changed.

To review or revert the changes later, keep your finance folder in a Git repository.

## Categories

The agent chooses the category of a merchant from the descriptions of the categories, declared in
`finance-tools.yml`. Without a description, it knows only the name of a category, and cannot
choose between similar ones, e.g. whether a bakery is a restaurant or a food shop: it then
proposes no categorization. Describe what each category contains, and what it does not:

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

See also [the default categories of the bank](#default-category-of-the-bank), in the same
section.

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
- When you choose a category, give more information, or ask to update a rule, it shares what you
  type, with the same files.

Every rule is still checked against all the transactions, shared or not. When a rule is
rejected, the agent gets the reason, with one of the labels whose category the rule alters.
