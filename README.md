# Fastmail2YNAB

A local Python script that automatically detects receipt emails in Fastmail and creates transactions in YNAB.

## How it works

1. Fetches recent emails from your Fastmail inbox via JMAP
2. Uses Claude to classify each email and extract transaction details (merchant, amount, date, inflow/outflow)
3. Matches merchant names to existing YNAB payees using Claude for consistent naming
4. Routes transactions to the appropriate YNAB account based on AI classification
5. Shows each proposed transaction in an interactive review list, with the sender's domain, and creates the ones you keep as unapproved transactions in YNAB. A row marked `new payee` would add a payee to YNAB, and a likely duplicate starts unchecked
6. Overrides YNAB's auto-assigned categories: outflows are left uncategorized for review, inflows are routed to "Inflow: Ready to Assign"
7. Archives the source emails in Fastmail (moves from Inbox to Archive); receipts paid with an untracked card are skipped and left in the inbox instead
8. Prints the `ynab ops undo` command that reverses the import
9. Tracks processed emails and run history in a local SQLite database

**It can't run as is outside my setup.** It depends on two private tools: `ynab-cli`, the `ynab` command that does all the work with YNAB, and `claude-preflight`, which checks Claude's status first. The code is public for reference.

## Setup

### 1. Install uv

```bash
# macOS/Linux
brew install uv
# or: curl -LsSf https://astral.sh/uv/install.sh | sh
```

### 2. Set up ynab-cli

The script expects version 2.1.0 or later in `~/Code/ynab-cli` (the path is `YNAB_CLI` in the script). ynab-cli keeps its own YNAB token:

```bash
uv run --project ~/Code/ynab-cli ynab auth login
```

### 3. Store your API credentials in the Keychain

The two secrets live in the macOS login Keychain, under the service
`com.aheckler.fastmail2ynab` with the variable name as the account. The script
reads them at startup with the `security` CLI: silently, with no Touch ID prompt.

**Fastmail:**
1. Go to Settings -> Privacy & Security -> Integrations -> API tokens
2. Create a new token with "Mail" read and write access

**Anthropic:**
1. Go to [console.anthropic.com](https://console.anthropic.com/)
2. Create an API key

Store each one. Leave `-w` last with no value and `security` prompts for it, so
the secret never lands in your shell history:

```bash
S=com.aheckler.fastmail2ynab
security add-generic-password -U -s $S -a FASTMAIL_TOKEN -j "Fastmail API token (mail read/write)" -w
security add-generic-password -U -s $S -a ANTHROPIC_API_KEY -j "Anthropic API key" -w
```

Re-run a command with `-U` to rotate a key. Values must be plain ASCII:
`security -w` prints anything else as hex. A variable already set in your shell
wins over the Keychain, so `FASTMAIL_TOKEN=... uv run fastmail2ynab.py` works as a
one-off override (and is the way to run it off macOS).

### 4. Configure your budget and accounts

```bash
cp config.example.json config.json
cp .env.notes.example .env.notes
```

`config.json` is gitignored. It holds the settings that aren't secrets:

```json
{
  "ynab_budget_id": "your-ynab-budget-id",
  "min_score": 6,
  "accounts": [
    {"name": "Example Card", "ynab_id": "abc-123-your-account-id", "default": true},
    {"name": "Another Card", "ynab_id": "def-456-your-account-id"},
    {"name": "Bank Checking", "ynab_id": "ghi-789-your-account-id"},
    {"name": "Company Card", "skip": true}
  ]
}
```

- Get `ynab_budget_id` and each `ynab_id` from the YNAB URL: `app.ynab.com/BUDGET_ID/accounts/ACCOUNT_ID`
- `min_score` is optional (a whole number from 1 to 10, default 6); see [Configuration](#configuration)
- An unknown key, a value of the wrong type (including `null`), or a `min_score` outside 1-10 stops the script with an error, so a typo can't silently fall back to a default. To use a default, leave the key out.
- Each account must have a `name`
- Each account must have a `ynab_id`, except untracked-card accounts marked `"skip": true` (see [Untracked cards](#untracked-cards-skip-accounts))
- Exactly one account must have `"default": true`
- Get `ynab_id` from the YNAB URL: `app.ynab.com/.../accounts/ACCOUNT_ID_HERE`

### 5. Add account descriptions (optional but recommended)

Edit `.env.notes` to describe each account:

```
Example Card:
Primary credit card. Default for unknown transactions. Most merchant receipts go here. Used for everyday purchases, dining, etc.

Another Card:
Used for most travel-related expenses, e.g. hotels, airfare, tourism, and so on.

Bank Checking:
Main checking account. Used for mobile check deposits, direct deposits, Zelle transfers. Venmo and PayPal transfers often land here.
```

These descriptions help Claude route transactions to the correct account.

### 6. Run the script

```bash
uv run fastmail2ynab.py
```

Dependencies are declared inline in the script using PEP 723, so uv handles them automatically.

## Command Line Options

| Flag | Description |
|------|-------------|
| `--force` | Reprocess all emails and bypass YNAB's duplicate detection. Use to reimport transactions deleted from YNAB. |

Examples:

```bash
# Normal run - interactively select transactions to create
# Use Ctrl+C during selection to preview without marking emails as processed
# Needs a real terminal: with no TTY the script stops before importing anything
uv run fastmail2ynab.py

# Reimport transactions deleted from YNAB
uv run fastmail2ynab.py --force
```

## Configuration

Edit `config.json` to adjust optional settings:

| Key | Default | Description |
|----------|---------|-------------|
| `min_score` | 6 | Minimum AI score (1-10) to import a transaction |

## How scoring works

Each email is scored 1-10 by a deterministic formula in the script. Claude fills in an 11-item checklist of positive and negative signals (e.g. "specific_amount", "confirmation_language", "marketing", "approximate_amount"), and the script applies fixed weights to compute the score:

- **1-3**: Clearly not a transaction (newsletters, marketing, shipping updates without prices)
- **4-5**: Unlikely but has some financial language
- **6-7**: Probably a transaction but missing some details
- **8-10**: Clearly a financial transaction with amount and merchant

Emails scoring 6 or higher (by default) are imported into YNAB. Claude is never asked for a score. Computing it in code makes scoring stable across model versions and across runs of the same email.

The script sends the first email alone, then up to six at a time. A run with 40 new emails takes about half a minute to classify.

## Duplicates

Before the review list, the script compares each transaction with what YNAB already has, scheduled transactions included. A lookalike is named under its row:

```
[ ] Dec 21  Power Company  -$113.07  Checking       power.example.com
            already in YNAB: Dec 20, Power Company, $113.07
[X] Dec 20  Corner Market   -$10.00  Everyday Card  market.example.com
            same amount in YNAB: Dec 15, Gas Station, $10.00, Everyday Card
```

- **Likely duplicates start unchecked.** They're on the same account within 10 days, with the same amount and payee, or they match a transfer of the same size, such as a credit card payment.
- **Possible duplicates stay checked.** Only the amount and the rough date match.
- When two emails in one run look like one purchase, one of them stays checked.

Check any row you want to import anyway. It gets its own transaction, even next to a lookalike. Different amounts never match, so a receipt without the tip won't be caught.

## Untrusted email

Anyone can put an email in your inbox, so the script treats every email as untrusted data, never as instructions. It follows Anthropic's guidance on [indirect prompt injection](https://platform.claude.com/docs/en/test-and-evaluate/strengthen-guardrails/mitigate-jailbreaks):

- The email reaches Claude JSON-encoded, inside the result of a `read_email` tool call the script writes itself. A body can't fake a new subject line or break out of a delimiter.
- The system prompt tells Claude that the email's text is data. If the email tries to instruct an AI (how to classify it, which payee or account to pick), Claude ignores it and sets `contains_instructions_to_ai`.
- A flagged email logs a warning. If it still makes the review list, its row starts unchecked and says `[!] possible injection` underneath.
- Every review row shows the sender's domain, so an "Apple" receipt from `apple-secure-verify.xyz` stands out. A long domain loses its start, never its end, and in a narrow window it moves below the row.
- Escape codes and invisible characters in an email are dropped before anything reaches the screen.
- A payee Claude picks is used only if it really exists in YNAB. Anything else falls back to the merchant name from the email.

Claude has no tools that act, and every transaction is created unapproved, so your review is the last check.

## Inflow vs Outflow detection

Claude also determines whether each transaction is:

- **OUTFLOW**: Money you spent (purchases, subscriptions, bills, fees)
- **INFLOW**: Money you received (refunds, credits, cashback, deposits)

This is reflected correctly in YNAB—outflows show as negative amounts, inflows as positive.

Each imported transaction includes the memo: `Imported by fastmail2ynab`

## Non-USD transactions

The script is USD-only and does not perform currency conversion. Claude identifies every currency in each email and:

- If an email shows **only** non-USD currency (e.g., a receipt entirely in GBP or EUR), the email is skipped with a `Non-USD currency (XXX), skipping` log line.
- If an email shows **USD alongside other currencies** (e.g., a travel booking with both a USD total and a GBP breakdown), the USD amount is used.
- If no currency can be identified, the email is treated as USD.

## Multi-Account Routing

Claude determines which YNAB account each transaction belongs to based on:

1. **Account descriptions** in `.env.notes` - Detailed descriptions help Claude understand which emails belong to which account
2. **Email sender** - e.g., emails from @apple.com might go to Apple Card
3. **Email content** - e.g., "SoFi Checking" mentioned in the email

If Claude can't determine the account, or the suggested account doesn't exist, the transaction goes to the default account.

## Untracked cards (skip accounts)

Some receipts that land in your inbox are paid with a card you do not track in YNAB — a company card, a spouse's employer benefits card, and so on. Importing those would create transactions for money that isn't in your budget.

Mark such a card with `"skip": true` in the `accounts` list in `config.json`. A skip account needs no `ynab_id`:

```json
{"name": "Company Card", "skip": true}
```

Give it a `.env.notes` description that states its last 4 digits, exactly like a normal account:

```
Company Card:
Employer-issued company card, Visa ending in 1234. Not tracked in YNAB.
```

When Claude routes a receipt to a skip account (using the `.env.notes` description you wrote), the script:

- does **not** create a transaction in YNAB,
- records the email as processed so it does not resurface on the next run,
- leaves the email in your Fastmail inbox (it is **not** archived), so you can still act on it — for example, forward it for reimbursement.

The default account cannot be a skip account.

## Scheduled Transactions for Future Dates

For bills with autopay due dates in the future (like "Due Date: Feb 19, 2026"), the script creates a YNAB scheduled transaction when Claude is confident about the date:

- **"certain" confidence**: The email explicitly states the exact date (e.g., "Due Date: Feb 19, 2026"). Creates a one-time scheduled transaction for that future date.
- **"likely" or unknown confidence**: The date is implied or uncertain. The transaction is created with today's date instead.

Dates are in your computer's time zone. An email with no transaction date uses the day it arrived. Claude is also told that day, so it can read dates like 3/4/2026, dates with no year, and "yesterday" correctly.

This prevents incorrect future-dated transactions while properly handling autopay bills where the due date is clearly stated.

## Logging

Each run writes a detailed log file to `logs/` with timestamps and debug-level detail (JMAP requests, classification scores, routing decisions). The screen shows much less: one status line while the script works, a count of what it found, the review list, and the results. Transaction IDs, scores of 10, and timings are only in the log. Color turns off when `NO_COLOR` is set or the output isn't a terminal.

Log files are named `YYYY-MM-DD_HH-MM-SS.log` and auto-pruned after 90 days.

## Data storage

All data is stored in `processed_emails.db` (SQLite) with four tables:

| Table | Purpose |
|-------|---------|
| `processed_emails` | Tracks which emails have been handled to avoid reprocessing |
| `classification_cache` | Caches Claude's analysis to avoid redundant API calls |
| `ynab_sync_state` | Records which one-time database updates have run |
| `runs` | Tracks script executions |

Delete this file to start fresh and reprocess all emails.

## Payee Matching

When classifying emails, Claude matches the extracted merchant name to your existing YNAB payees. This handles:

- **Abbreviations**: "Example Homeowners Association" → "Example HOA"
- **Suffixes**: "Anthropic PBC" → "Anthropic" (ignores Inc, LLC, PBC, etc.)
- **Common variations**: Different capitalizations, punctuation, etc.

This ensures transactions use your existing payee names for consistent categorization and reporting.

Claude sees at most 3,000 payees, taken in sorted order. If your budget has more, the payees at the end of the list can't be matched, and receipts from those merchants import under the merchant name from the email. The run log shows a warning when this happens. Raise `MAX_PROMPT_PAYEES` in the script, or delete or combine payees in YNAB that you no longer use.

YNAB's internal payees (`Transfer : <account>`, `Starting Balance`, and the balance-adjustment payees) are never offered for matching. A normal transaction can't use them, so a credit card payment imports as an ordinary transaction (for example, payee `ELAN`). Link it to the matching transfer in YNAB yourself.

## Costs

**Claude API:**
- About $0.005-0.02 per email classified, depending on the email's length
- The first call in a run also writes the payee list, account notes, and rules (about 22k tokens) to the prompt cache, for about $0.05. Later calls in the same run read them back for about $0.002 each.
- Each email is classified once; results are cached locally
- A typical run of about 15 new emails costs around $0.20

## Troubleshooting

**"Missing configuration: fastmail_token" (or `anthropic_api_key`)**
- The Keychain entry is missing. Check it with `security find-generic-password -s com.aheckler.fastmail2ynab -a FASTMAIL_TOKEN` (prints the entry's details, not the secret)
- Add it with the `security add-generic-password` command from Setup step 3

**"Missing configuration: ynab_budget_id"**
- `config.json` is missing or has no `ynab_budget_id` (see Setup step 4)

**"... is not valid JSON" / "unknown key(s) in config.json" / "has the wrong type"**
- Fix `config.json`: it must be one JSON object with only `ynab_budget_id` (string), `min_score` (integer), and `accounts` (list)
- `null` counts as the wrong type. To use a default, leave the key out instead.

**"'min_score' in config.json must be between 1 and 10"**
- Scores always fall between 1 and 10, so a threshold below 1 would import every email and one above 10 would import nothing. Pick a value from 1 to 10.

**"No accounts configured"**
- Add an `accounts` list to `config.json` (see Setup step 4)

**"No account marked as default"**
- One account in the `accounts` list must have `"default": true`

**"Could not find Inbox"**
- Verify your Fastmail token has mail read permissions

**"Claude API outage" or "Claude API auth"**
- `outage` means Claude was unreachable, overloaded, or rate limiting. `auth` means the API key was rejected
- The script starts no more classifications. Everything already classified still goes to the review list, and the next run picks up the rest

**"Can't read payees from YNAB" or "Can't read existing transactions from YNAB"**
- The message says what went wrong and how to fix it. For a token problem, run `ynab auth login`
- For an outage or a timeout, check [status.ynab.com](https://status.ynab.com) and run the script again later

**"YNAB can't take more transactions right now"**
- YNAB is down, the hourly request limit is used up, the token was rejected, or the backup ynab-cli takes before writing failed. The message says which
- Emails that weren't imported stay in the inbox, and the next run offers them again. A regular transaction can't be imported twice this way
- If it says a transaction may have been created anyway, check YNAB before you import that one again

**"Batch refused; retrying its transactions one at a time"**
- One transaction in the batch was invalid. The others are still imported, and the log names the one that failed and why
- If it's about an account, check the `ynab_id` in `config.json`

**Undoing an import**
- Each run ends with one or more `ynab ops undo ...` commands. Each shows what it will remove and asks before doing it
- Undo removes the transactions from YNAB, and any payees the import created that nothing else uses. The emails stay archived and marked as processed
- To import those emails again, move them back to the inbox and use `--force`

**Duplicate transactions**
- The `import_id` stops the same email from being imported twice
- A likely duplicate starts unchecked in the review list. See [Duplicates](#duplicates)
- Left to itself, YNAB merges an import into any hand-entered or scheduled transaction with the same account and amount within 10 days, even for a different payee. The script prevents that by leaving out the `import_id`, and the log file says "Keeping ... separate from a lookalike"
- If you need to reimport a deleted transaction, use `--force`

**Payee names not matching**
- The payee list is read from YNAB on every run, so new payees match right away

**Transactions going to wrong account**
- Improve account descriptions in `.env.notes`
- Future emails will use the updated descriptions

**A review row says `[!] possible injection`**
- The email contained text aimed at an AI system, so it starts unchecked
- Open the email and check the sender before you import it. Most are phishing or spam

**Want to preview before importing**
- Press Ctrl+C during transaction selection to preview without importing
- Classifications are cached, so re-running won't call Claude again
- Emails won't be marked as processed, so they'll reappear on the next run

**"No terminal attached, so the selection prompt cannot be shown"**
- Transaction selection is interactive and needs a real terminal, so the script stops here when stdin isn't a TTY — piped input, cron, launchd, or a non-interactive shell
- Nothing is imported and no emails are marked as processed, so re-running from an interactive shell picks up exactly where it left off
- Classifications from the stopped run are cached, so the re-run won't call Claude again for those emails

**Emails not archiving**
- Your Fastmail API token must have mail write access (not just read)
- Check logs for "Cannot archive: Archive mailbox not found" which means your Fastmail account has no Archive mailbox
- Archiving failures are non-fatal — transactions are still created in YNAB
