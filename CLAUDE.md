# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Documentation Requirements

**When adding new features or making significant changes, always update:**

1. **This file (CLAUDE.md)** - Update CLI flags table, architecture section, data structures, etc.
2. **README.md** - Update user-facing documentation including CLI options, examples, and troubleshooting
3. **Module docstring** in `fastmail2ynab.py` - Update the Usage section with new flags

Keep documentation consistent across all three locations.

## Project Overview

A Python script that automatically imports receipt emails from Fastmail into YNAB (You Need A Budget). It uses Claude AI to classify emails and extract transaction details.

## Running the Script

```bash
uv run fastmail2ynab.py
```

Dependencies are declared inline using PEP 723 script metadata, so uv handles them automatically.

**The script needs a real terminal.** Transaction selection goes through `questionary`/`prompt_toolkit`, which raise an opaque `OSError` from inside the asyncio event loop when stdin isn't a TTY. `select_transactions_interactive()` guards on `sys.stdin.isatty()` and returns `None` instead, which the caller already handles as "import nothing, mark nothing." So a piped, cron, launchd, or agent-shell invocation classifies emails (caching the results) and then stops cleanly before the import phase. Don't test end-to-end behavior through a non-interactive shell; it will always stop at that point.

## CLI Flags

| Flag | Description |
|------|-------------|
| `--force` | Reprocess all emails and bypass YNAB's duplicate detection. Use to reimport transactions deleted from YNAB. |

## Verification

Verification runs automatically via a PostToolUse hook after editing Python files. The hook:
- Auto-fixes linting issues (`ruff check --fix`)
- Auto-formats code (`ruff format`)
- Type-checks (`pyright`)

To test the CLI:

```bash
uv run fastmail2ynab.py --help
```

Ten test files run standalone, no pytest needed. Each has its own PEP 723 header, which must list every dependency `fastmail2ynab.py` imports — including `claude-preflight` and its `[tool.uv.sources]` path entry. Adding an import to the script without updating all ten headers breaks them with `ModuleNotFoundError`.

```bash
uv run test_compute_score.py     # score is a pure function of the checklist
uv run test_ynab_cli.py          # the ynab layer against a fake `ynab`: rows sent, every failure path, payees, whole runs
uv run test_duplicates.py        # what counts as a duplicate, and which rows go to YNAB without an import_id
uv run test_dates.py             # dates are local, not UTC (evening emails, evening runs, arrival dates)
uv run test_secrets_loader.py    # Keychain loader + config.json reader contract
uv run test_response_parsing.py  # text read by block type; refusal/max_tokens/parse-failure handling
uv run test_api_outage.py        # emails overlap after the first; an outage or Ctrl+C starts no new calls and keeps finished ones; review order
uv run test_prompt_caching.py    # static prompt is one cached system block, identical for every email; email only in the tool_result; arrival date only in the instruction; no score asked for
uv run test_untrusted_email.py   # matched_payee checked in code; review row shows sender and injection flag, no escape codes; flag survives the cache
uv run test_screen.py            # rows fit any width and line up; inbox summary; status line, color, NO_COLOR, piped output
```

Each test file imports `fastmail2ynab`, which runs `load_secrets()` and `load_local_config()` at import. So every test process silently reads the real Keychain entries and the real `config.json` (a missing `config.json` is fine: it loads as `{}`). `test_secrets_loader.py` and `test_ynab_cli.py` stub `subprocess.run`, and the first uses scratch config files, so it never depends on the real ones.

## Architecture

The entire application is in a single file (`fastmail2ynab.py`) with these main components:

1. **Fastmail JMAP integration**: Fetches recent emails using the JMAP protocol (up to 200KB per body value). HTML bodies are converted to plain text with `html2text` before being passed to Claude. The `text/plain` alternative is preferred unless it's a stub ("please enable HTML") or a broken CSS-source dump (some senders, notably Shopify/Klaviyo, emit their stylesheet as plaintext); in those cases the HTML alternative is used. Archives successfully imported emails after YNAB upload.
2. **Claude classification**: Uses Claude API to fill in a checklist, which code turns into a 1-10 score, and extract transaction data (merchant, amount, currency, date, date_confidence, inflow/outflow, account). When an email shows multiple currencies, Claude picks the USD amount; when only non-USD currencies appear, the email is skipped (no conversion performed). The model is `CLAUDE_MODEL` (Claude Sonnet 5.6). The request uses structured outputs (`output_config.format` with `CLASSIFICATION_SCHEMA`, whose checklist keys are built from `CHECKLIST_WEIGHTS`), so a successful response is schema-valid JSON with nothing to extract; there is no regex fallback. The prompt is split for prompt caching: `_classification_system_prompt()` builds the static part (untrusted-content policy, payee list, account list, rules; about 22k tokens) and `classify_email()` sends it as one `system` block with `cache_control: {"type": "ephemeral"}`. The email never goes in a plain user turn. `_classification_messages()` builds a prewritten `read_email` `tool_use` turn and its `tool_result`, which holds a source line and the email (from, subject, body) JSON-encoded, followed by a separate text block with the instruction to classify. That block also gives the email's local arrival date (`received_date()`), so Claude can settle dates like 3/4/2026, missing years, and "yesterday". It's there because Fastmail supplies it, not the sender, and because it varies per email. The prompt says never to return it as the transaction date when the email gives none: `transaction_date` is worth 2 points, and the script has its own fallback. The request sends `tools=[READ_EMAIL_TOOL]` and `tool_choice: {"type": "none"}`. This follows Anthropic's indirect-prompt-injection guidance (untrusted content only in tool results, JSON-encoded, instructions outside the result) and copies scan-namer's pattern. Live-tested 2026-11-27: an injected receipt was flagged and its instructions ignored, and the second call read the cache. The static tool definition renders ahead of `system`, so it sits inside the cached prefix. The first call in a run writes the cache and later calls read it at a fraction of the input price; each call logs a `Token usage` DEBUG line with `cache_write` and `cache_read`. The schema also has a required `contains_instructions_to_ai` boolean, outside the checklist so it never changes the score. Claude sets it when an email addresses an AI; the loop logs a WARNING, and the review row starts unchecked with an `[!] possible injection` line below it. It is cached in its own `classification_cache` column (older rows read as not flagged). Keep `_classification_system_prompt()` a pure function of the payees and accounts: anything per-email or time-dependent in it changes the prefix and silently turns caching off. `test_prompt_caching.py` pins this. It sets `thinking: {"type": "adaptive"}` explicitly (also the model's default) and `effort` from `CLAUDE_EFFORT` (`medium`), so a response can contain thinking blocks ahead of the JSON. Always pull response text with `_response_text()`, which selects blocks by `.type == "text"` — never index `message.content[0]`, which is a `ThinkingBlock` whenever Claude decides to reason about an email. `max_tokens` (16000) caps thinking and response text combined. `_classification_from_message()` checks `stop_reason` before reading content (see "Classification Checklist" below for how each outcome is handled).
   **Several emails at once:** `_classify_emails()` sends the first email alone, because a cache entry can be read only once the response that writes it has begun. The rest go through a pool of `CLASSIFY_WORKERS` (6) threads sharing one client. Worker threads only call Claude; the main thread does every database write, caching each result as it arrives. The main loop then goes through the results in inbox order, so the review list order doesn't depend on timing. On 2026-12-29, 40 emails took 23 seconds; one at a time, their calls would have added up to nearly two minutes.
3. **YNAB, through ynab-cli**: The script never calls YNAB's API. `run_ynab()` is the only function that runs the `ynab` command (`~/Code/ynab-cli`, 2.1.0 or later), and it reads the JSON that prints. See "The YNAB layer" below.
4. **Payee name matching**: Claude matches merchant names to existing YNAB payees, handling abbreviations and variations. Only the first `MAX_PROMPT_PAYEES` (3000) payees in sorted order go into the prompt. Past that, the payees at the end of the sort can't be matched, so their receipts import under Claude's raw merchant name, which makes a new payee unless YNAB has that exact name; the run logs a WARNING when this happens. The prompt asks Claude to pick only from the list, and `_validated_payee()` enforces it in code: an exact match is kept, a case-only mismatch returns YNAB's spelling, and anything else is dropped so the merchant name is used. That covers cached results too. The cap was 2000 until Oct 2026 (at ~1,940 payees). The better long-term fix is to send only recently used payees rather than cutting alphabetically. YNAB's internal payees (`YNAB_INTERNAL_PAYEE_PREFIXES`: `Transfer : `, `Starting Balance`, the balance-adjustment payees) are never offered: `load_payees()` drops them, because a normal transaction can't use them. `choose_payee()` makes the final pick: Claude's match, else the merchant name if YNAB has it in any capitalization, else a new payee (cut to 50 characters), else "Unknown" when the merchant is missing or reserved. The review list notes `new payee` under a row whose payee would be created. The script never creates real YNAB transfers: each transfer arrives as one email per side, and each email would create its own full transfer
5. **Multi-account routing**: Claude determines which YNAB account each transaction belongs to based on account descriptions in `.env.notes` (accounts themselves are listed in `config.json`). Accounts marked `"skip": true` are untracked cards (e.g. company cards); receipts routed to them are recorded as processed but never imported.
6. **Scheduled transactions**: Future dates (like autopay due dates) with "certain" confidence become YNAB scheduled transactions; others are capped to today. "Today", and the date taken from an email's arrival time, are local (`local_today()`), never UTC: ynab-cli refuses a transaction dated after the local today, and one bad row fails its batch
7. **SQLite database**: Four tables - `processed_emails` (tracking), `classification_cache` (Claude results), `ynab_sync_state` (one-shot migration markers; the name is from when it also tracked payee syncing), `runs` (script execution history). `init_db()` drops the old `ynab_payees` table and its sync keys. At the start of each `_process_emails_impl` call (every real run, not on `--help` or import), two one-time backfills run in sequence, each gated by its own marker in `ynab_sync_state` and wrapped in `try/except sqlite3.Error` so a transient SQLite failure doesn't abort the whole run: (1) `cache_backfill_checklist_v1` deletes `classification_cache` rows pre-dating the `checklist_json` column; (2) `cache_backfill_checklist_v2` recomputes the `score` column in place for rows with a valid checklist, deleting rows whose checklist is unusable. Future migrations follow the same pattern — new function, new marker key, appended to the wrapped call sequence.
8. **File-based logging**: Each run writes a detailed log to `logs/YYYY-MM-DD_HH-MM-SS.log` (DEBUG level). The screen gets INFO and up, minus lines logged with `extra=FILE_ONLY`. Logs auto-prune after 90 days. See "The screen" below.

## The screen

Everything except the review list goes through `log`, to stderr. `_Console` is the handler that draws it.

- `_status(text)` shows what the run is doing on one line that replaces itself. It never reaches the log file, and it shows only in a real terminal. `_status()` clears it.
- `extra=FILE_ONLY` keeps a line off the screen: IDs, timings, the closing statistics. `extra=HEADING` makes it bold with a blank line above.
- Don't put color codes in a message. `_Console` strips every control character, because subjects and merchants come from untrusted email, and then adds its own color. Text that skips `_Console` (the review list) goes through `_printable()`.
- Color needs a terminal and no `NO_COLOR`. It never carries meaning alone: warnings also say "Warning:".
- `_inbox_summary()` accounts for every new email exactly once. A new way to skip an email needs a count there, or it shows up as "left for the next run" or "unusable".
- `_fit_columns()` sizes the review list and the results. When space runs out, senders shrink from the left (the end holds the registered domain), then payees, and then senders move below their rows.
- A review row's title is a list of (style, text) pieces. questionary draws a plain string in reversed colors when it's checked.
- Unchecked rows are marked processed for good, so the results list them under "Left out".

## The YNAB layer

ynab-cli owns the YNAB token, the hourly request limit, backups, and the undo log. Its `README.md` and `DESIGN.md` are the contract: commands, JSON shapes, and exit codes. Run it as a command and read its JSON; never import its code.

- `run_ynab(args, rows)` adds `--plan <ynab_budget_id> --json --no-input`, sends rows on stdin, logs the command's notices at DEBUG, and raises `YnabCliError` on failure. The child's environment leaves out this script's secrets and `VIRTUAL_ENV`. It has no timeout on purpose: killing a write midway is worse than waiting, and ynab-cli times out each request.
- `load_payees()` returns `{name: payee ID}`. It runs every time (one small request) and is also the check that YNAB is up.
- `create_transactions()` sends up to 50 rows per `ynab tx create --file - --yes`. `create_scheduled()` creates one scheduled transaction per command. Both pass `--yes` because Adam's selection in the review list is the approval.
- Every row says its category: `uncategorized` for outflows, "Inflow: Ready to Assign" for inflows. Leave both out and YNAB picks one. ynab-cli clears the category YNAB fills in and checks that it stayed clear, so there are no waits here.
- Amounts go as exact strings (`_amount_text()`), accounts and existing payees by ID. Names in `config.json` differ from YNAB's.

What each outcome means:

| Outcome | What the run does |
|---|---|
| `created` | Marks the email processed and archives it |
| `matched`: YNAB merged it into another transaction | Same. That row keeps its payee, and undo leaves it alone. Rare, since `merge_risk()` heads these off |
| `duplicate`: the `import_id` is already used on the account (exit 6) | Marks it processed, counts it as already in YNAB |
| `failed`: refused, or missing from YNAB's answer | Counts an error, leaves the email for the next run |
| `unsent`: outage, rate limit, token, or failed backup | Stops writing, leaves the emails for the next run |

- One bad row fails a whole batch (`YnabCliError.is_bad_row`: exit 2 before anything was sent, or a 400 or 404 from YNAB). The batch is then retried one row at a time, after reloading payees, since ynab-cli may have made the new ones already. If it did, the refused write's op ID is printed too, because only that one can undo them.
- A write can fail after YNAB saved it. The error then carries an `op_id`, and `ynab ops show OP_ID` has the `result`. `_write_ynab()` reads it, so those rows still count as imported.
- Transactions with an `import_id` go first, in batches. After a timeout, that ID makes sending one again safe. Then come regular ones without it (`create_separately()`), then scheduled ones (`create_scheduled()`), one per command. Nothing stops a second copy of those, so after a timeout the run warns to check YNAB first.
- Each run ends by printing `ynab ops undo OP_ID` for every write. Undo removes the YNAB rows. The emails stay archived and processed.

## The duplicate check

Two separate problems, both about transactions that look alike:

**1. Suggesting what YNAB already has.** Right before the review list, `load_existing_rows()` reads YNAB's transactions and scheduled transactions (two requests), and `find_duplicates()` compares each suggestion with them. If that read fails, the run stops before the review: a list with no warnings would look like a clean one.

- **Likely duplicate, starts unchecked:** same account, within 10 days (`LOOKALIKE_WINDOW_DAYS`), and either the same amount and payee, or a transfer of the same size in either direction.
- **Possible duplicate, stays checked with a note:** the same amount within 10 days, but a different payee or account.
- **Two emails in one run:** the likely rule also compares suggestions with each other. One copy stays checked: the one whose payee YNAB already has, otherwise the first listed. A row flagged as a possible injection never counts as the copy to keep.

The reason goes on its own line under the row, because a narrow terminal cuts off long rows. Nothing is hidden. After the review, a `Duplicate check:` DEBUG line per match says whether it was imported, as evidence for hiding the certain ones later.

The rule comes from a backtest on June to December 2026: it unchecks 62 of the 125 rows Adam unchecked himself, and 1 of 317 real imports. Don't let a matching date and amount uncheck a row with a different payee. That catches 10 more, but separate purchases on one day do cost the same.

**2. YNAB merging separate transactions.** A create with an `import_id` counts as an import. YNAB merges it into any plain transaction (no `import_id`, nothing merged into it yet), transfers included, with the same account and amount within 10 days, **whatever the payee**, and the import disappears. A scheduled transaction does the same to an earlier import when the web app enters it. Leaving out the `import_id` prevents both (all tested live on 2026-12-28; see gotcha 16 and DC01 to DC07 in ynab-cli's `docs/reference.md`). So `merge_risk()` looks for such a lookalike for each row still selected, and that row goes without an `import_id`. The cost: selecting a true duplicate now makes a second transaction instead of a quiet merge.

Known gaps: amounts that differ (tips, split shipments) never match, and a lookalike scheduled after the import can still absorb it.

## Key Data Structures

- `Account`: name, ynab_id, notes, default, skip (for multi-account routing; `skip` marks an untracked card, and `ynab_id` is `None` for skip accounts)
- `Email`: id, subject, from_email, received_at, body
- `ClassificationResult`: score (1-10), is_inflow, merchant, amount, currency (3-letter ISO code; non-USD values cause the email to be skipped), date, date_confidence ("certain"/"likely"/None), description, reasoning, account_name, checklist, contains_instructions_to_ai (possible prompt injection; never affects the score)
- `ReviewRow`: date, payee, amount, is_inflow, score, account, sender_domain, flagged, new_payee, duplicate, likely_duplicate, scheduled (one row of the review list and the results; `_review_title()` and `_row_text()` render it)
- `PendingTransaction`: email_id, account_id, amount, date, payee_name, memo, import_id (None for a scheduled transaction or one with a merge risk), is_inflow, is_scheduled (used for batch creation and scheduled transactions)
- `ExistingRow`: a transaction to compare against, from YNAB or this run (amount in signed milliunits; `can_absorb` means YNAB could merge an import into it)
- `DuplicateMatch`: reason, likely
- `YnabWrite` / `YnabOutcome`: what one create call did, with one outcome per transaction in the order given, the op IDs to undo, and whether to stop writing

### Classification Checklist

Claude uses an explicit checklist to score emails, making classification stable and predictable:

**Positive signals (weighted):**
| Signal | Weight | Rationale |
|--------|--------|-----------|
| `specific_amount` | +3 | Core requirement for any transaction |
| `confirmation_language` | +3 | Distinguishes receipts from notices |
| `transaction_date` | +2 | Strong transaction indicator |
| `payment_method` | +2 | Confirms payment occurred |
| `merchant_identified` | +1 | Helpful but common in all emails |
| `account_match` | +1 | Bonus for account routing |

**Negative signals (weighted):**
| Signal | Weight | Rationale |
|--------|--------|-----------|
| `marketing` | -5 | Never import marketing emails |
| `balance_credit` | -4 | Not real money movement |
| `shipping_only` | -2 | Financial data present, just not a charge |
| `reminder_only` | -2 | May have amount, but no transaction yet |
| `approximate_amount` | -5 | Amount would be wrong; real receipt comes later |

**Score calculation (deterministic, computed in code):**
1. Start with base score of 3
2. Add positive weights for TRUE signals
3. Subtract negative weights for TRUE signals
4. Clamp to range 1-10

The script computes this in `compute_score()` from the checklist Claude returns. Claude is never asked for a score and never sees the weights; `CHECKLIST_WEIGHTS` in `fastmail2ynab.py` is the only copy. Don't move the rationales above into the prompt's checklist definitions. That was tried on 2026-12-29, and "the real receipt comes later" made Claude mark an exact autopay amount as approximate. After any prompt change, compare old and new on real emails: the unit tests can't catch this.

A missing or malformed checklist (wrong key set, missing keys, extras) is treated as a parse failure: `_classify_emails()` doesn't cache it and the main loop `continue`s before `mark_processed` runs, so the email stays in the inbox and is genuinely re-classified on the next run. The same applies to JSON-decode failures and other parse errors — any `ClassificationResult` whose `reasoning` starts with `"Failed to parse"`, `"Parse error"`, or `"Failed to compute"` is treated as transient (`_is_parse_failure()`).

Three `stop_reason` values are handled before any parsing:

- `"max_tokens"`: the response is treated as failed even if its text parses (reasoning `"Failed to parse: response hit max_tokens"`), so it is transient and retried next run.
- `"schema_enforcement_failed"` (new with Sonnet 5.6): Claude's output never matched `CLASSIFICATION_SCHEMA`, so it is discarded and retried next run in the same way.
- `"refusal"`: a safety classifier declined the email. The result is score 0 with reasoning `"Refused by Claude (<category>)"` and a console WARNING. This is deliberately *not* transient: it is cached and marked processed (left in the inbox, not archived), so a refused email isn't re-sent on every run. There is no server-side fallback model.

An API exception from `classify_email()` is never cached or marked processed. If `claude_preflight.api_error_kind()` calls it an outage (connection error, timeout, 429, 5xx, 529) or an auth error (401, 403), the thread that sees it sets a stop flag, so no new call starts for the rest of the run. Calls already in progress finish, and good results are kept. One WARNING gives the number of emails left. The run continues to the review step with everything classified, including emails cached by earlier runs. Any other exception is a per-email error: `_classify_emails()` returns it, and the main loop raises it for that email only. Ctrl+C also starts no new calls.

**Model and effort:** on 2026-12-29, Sonnet 5.5 at `high` and Sonnet 5.6 at `medium` and `high` were compared on 40 past emails, and 10 borderline ones were repeated 4 times each. In the full pass, all three gave the same amounts and dates and would have offered the same rows for review. `high` was slower and cost more than `medium` on 5.6 without a better result.

**Example scores:**
- Amazon shipping (amount + merchant + shipping_only): 3 + 3 + 1 - 2 = **5**
- School notification (merchant + reminder_only): 3 + 1 - 2 = **2**
- Apple purchase receipt (all positives, no negatives): 3 + 3 + 3 + 2 + 2 + 1 + 1 = **10** (clamped)
- Cell plan renewal ("$5 + taxes", reminder + approximate): 3 + 3 + 2 + 1 + 2 - 2 - 5 = **4**

## Configuration

Secrets and settings live in two different places, on purpose.

### Secrets: the macOS Keychain

`FASTMAIL_TOKEN` and `ANTHROPIC_API_KEY` are generic passwords in the login Keychain under the service `com.aheckler.fastmail2ynab`, with the variable name as the account. Each entry carries a `-j` comment saying what it is and where to get a new one. This follows Adam's naming convention for hand-made Keychain entries. The YNAB token isn't one of them: ynab-cli stores its own (`ynab auth login`), and a missing or rejected one stops the run with that command as the fix.

`load_secrets()` runs at import. For each name in `SECRET_NAMES` it runs `/usr/bin/security find-generic-password -s ... -a NAME -w` and exports the value into `os.environ`. That read is silent: no Touch ID, no 1Password, nothing that can block. The rules:

- A variable already in the environment, even an empty one, wins and is never looked up. That keeps `FASTMAIL_TOKEN=... uv run fastmail2ynab.py` working as an override, and is the only source off macOS.
- A missing entry leaves the variable unset. The "Missing configuration" check at the start of `process_emails()` reports it and prints the `security add-generic-password` command.
- Only the trailing newline is stripped (`removesuffix`, not `strip`), so values come back exactly.
- Values must be printable ASCII. `security -w` prints anything else as hex, which would silently corrupt the secret.

Until 2026-10-31 these came from a 1Password Environments FIFO mounted at `.env`. That needed 1Password unlocked, a timeout thread, and Touch ID approval, and an unattended read hung or came back empty. Don't bring back `.env` or `python-dotenv`.

### Settings: `config.json`

`config.json` sits next to the script and is gitignored, because the repo is public and the budget and account IDs are Adam's. `config.example.json` shows the shape. `load_local_config()` reads it once at import into `LOCAL_CONFIG`:

- `ynab_budget_id` (string): target YNAB budget
- `min_score` (integer 1-10, default 6): minimum AI confidence score to import
- `accounts` (list): account configurations, format below

A missing file loads as `{}` so tests can import the module; the startup checks then report what's missing. A file that exists but isn't a JSON object, has an unknown key, or has a value of the wrong type exits with a message. A `bool` doesn't count as an int, and `null` is a wrong type, not a request for the default: leave a key out to get its default. `min_score` must also fall in `MIN_SCORE_RANGE` (1-10). `compute_score()` clamps every score to that range, so a value below 1 would import everything and one above 10 nothing. Because of these checks, `min_score` can never reach the startup "Missing configuration" check. That's stricter than the old `MIN_SCORE` env var, which silently fell back to 6 on a bad value.

### `accounts` format:
```json
[
  {"name": "Chase Freedom", "ynab_id": "abc-123", "default": true},
  {"name": "Apple Card", "ynab_id": "def-456"},
  {"name": "SoFi Checking", "ynab_id": "ghi-789"},
  {"name": "Company Card", "skip": true}
]
```

Requirements:
- Each account must have a `name`
- Each account must have a `ynab_id`, except accounts marked `"skip": true`
- Exactly one account must have `"default": true`; the default cannot be a skip account
- Account names must be unique

### Untracked cards (skip accounts)

An account marked `"skip": true` represents a card not tracked in YNAB (e.g. a company card). It needs no `ynab_id`, but it still needs a `.env.notes` description stating the card's last 4 digits — that is what Claude routes by, the same as for a normal account. When a receipt is routed to a skip account, the processing loop skips it: the email is recorded as processed so it does not resurface, but left in the Fastmail inbox (not archived) so it can still be acted on.

### Account descriptions in `.env.notes`:
```
Chase Freedom:
Primary credit card. Default for unknown transactions.

Apple Card:
Goldman Sachs Apple Card. Emails from @apple.com with "Apple Card Transaction".
```

The `.env.notes` file provides detailed descriptions to help Claude route transactions to the correct account. Account names must match exactly with the names in `config.json`'s `accounts`.

## Dependencies

Uses `requests` for Fastmail, `anthropic` for Claude API, the macOS `security` CLI (no Python package) for secrets, the `ynab` command (from `~/Code/ynab-cli`, run with `uv run --project`) for everything YNAB, `html2text` for converting HTML email bodies to plain text, `questionary` for interactive prompts, `claude-preflight` (editable, from `~/Code/claude-preflight`) for the pre-run Claude status gate. Tests are plain scripts with `assert`, run via `uv run` — no test framework.
