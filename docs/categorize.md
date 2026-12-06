# Categorize

The command `categorize` categorizes the uncategorized transactions, i.e. those of category
`unknown/unknown` in the monthly files: it asks a coding agent, [Claude
Code](https://code.claude.com/docs), to improve the auto-complete rules of `finance-tools.yml`,
then applies them.

The rules often miss transactions when a bank changes the label of a merchant, e.g. after paying
with another card or another bank: `STREAMPLUS` becomes `STREAMPL`, `STREAMP` or `Streamplus`. The agent
links such labels to the existing rules and to the transactions already categorized, and updates
the expressions of the rules, or adds new ones.

```sh
# Categorize the uncategorized transactions of all months
finance-toolkit categorize

# Only those of November 2026
finance-toolkit categorize --month 2026-11

# Print the changes of the rules, without applying them
finance-toolkit categorize --dry-run
```

## How It Works

1. The command collects the uncategorized transactions of the monthly files. Those that a rule
   matches, e.g. a rule added by hand since their import, are categorized without the agent.
2. The agent gets, in a temporary directory that it can only read:
   - `uncategorized.csv`: the other uncategorized transactions, with the details given by the bank
     in the files of the download directory, if any (e.g. the category of the bank, or a simplified
     label of the merchant).
   - `history.csv`: the labels of the categorized transactions, with their type, category,
     accounts, and the rule categorizing them, if any.
   - `rules.csv` and `categories.txt`: the rules and the categories.

   It proposes to update the expression of rules, or to add rules. It cannot run commands, edit
   files, or access the web.
3. The command checks each change against all the transactions, and rejects those which:
   - change the category of a categorized transaction, given by a rule or by hand,
   - categorize no uncategorized transaction,
   - use an unknown category or type, or an invalid regular expression.
4. It writes the accepted changes into `finance-tools.yml`: an updated rule gets its new
   expression, and the new rules are appended at the end of `auto-complete`, in the style of the
   last rule. The formatting and the comments of the file are kept.
5. It categorizes the uncategorized transactions with the rules, in the monthly files. The other
   transactions are not changed. Then run the command `merge` to update `total.csv`.

Running the command again changes nothing more, unless the agent finds new changes. To review or
revert the changes, keep your finance folder in a Git repository.

## Setup

Install [Claude Code](https://code.claude.com/docs) and log in, so that the command `claude` is
available. The command runs it in print mode (`claude --print`), which can take a few minutes.

To run it at the end of the command `move`, for the months of the transactions moved, and to set
the path of Claude Code, add the following section to `finance-tools.yml`:

```yaml
categorize:
  # Run the command `categorize` at the end of the command `move`. Default: false.
  after-move: true
  # The executable of Claude Code. Default: claude.
  command: /usr/local/bin/claude
```

## Privacy

The command sends the files listed above to Claude Code, and so to its model provider: the labels,
dates, amounts and accounts of the uncategorized transactions, the details of the downloaded
files, the labels and categories of the categorized transactions, and the rules.
