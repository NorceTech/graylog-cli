---
name: graylog-cli
description: Query and analyze Graylog logs from the terminal. Use when debugging issues, investigating errors, analyzing system behavior, or monitoring log patterns in Graylog. Supports search, aggregation, stream inspection, and system health checks.
argument-hint: <command> [args]
---

# Graylog CLI

A command-line interface for Graylog. Runtime command success output is JSON on stdout, and runtime command failures are JSON on stderr. Clap help/version output remains plain text. No interactive prompts.

## When to Use

- **Debugging**: Investigate errors, trace request flows, find root causes
- **Monitoring**: Check error rates, count by log level, verify system health
- **Investigation**: Search for specific patterns, aggregate trends, explore streams
- **CI/automation**: Non-interactive JSON output, exit codes for scripting

## Prerequisites

- A running Graylog instance with an access token
- The `graylog-cli` binary on PATH
- No TTY required. All commands are non-interactive

## One-Time Auth

Store credentials before running any query. Re-running overwrites without prompting.

```bash
graylog-cli auth --url <URL> --token <TOKEN>
```

- `<URL>` is the Graylog base URL, e.g. `https://graylog.example.com`
- `<TOKEN>` is a Graylog access token. Use an environment variable in practice: `$GRAYLOG_TOKEN`

Config is stored at:

| Condition                        | Path                                                    |
| -------------------------------- | ------------------------------------------------------- |
| `XDG_CONFIG_HOME` is set (Linux) | `$XDG_CONFIG_HOME/graylog-cli/config.toml`              |
| macOS default                    | `~/Library/Application Support/graylog-cli/config.toml` |
| Linux default                    | `$HOME/.config/graylog-cli/config.toml`                 |
| Windows default                  | `%APPDATA%\graylog-cli\config.toml`                     |

On Unix, directory permissions are `0700` and file permissions are `0600`. On Windows, NTFS ACLs inherit from the parent directory — no explicit permission hardening is applied.

## Profiles (Multiple Graylog Instances)

Profiles live in the same `config.toml` file above. Each profile is a complete set of credentials under `[profiles.<name>]`, plus an `active_profile` pointer naming the default:

```toml
active_profile = "prod"

[profiles.prod]
url = "https://graylog.example.com"
token = "your-access-token"

[profiles.staging]
url = "https://staging.graylog.example.com"
token = "staging-access-token"
```

Per-profile cache files (`fields-<profile>.json`) sit next to `config.toml`, so switching profiles never serves stale field lists from another instance. A legacy single-credential file (`[graylog]` table, no profiles) migrates automatically on first load into `profiles.default` without re-auth.

```bash
graylog-cli auth --url <URL> --token <TOKEN>              # writes profile "default"
graylog-cli --profile staging auth --url <URL> --token <TOKEN>  # writes profile "staging"

graylog-cli profiles list              # list profiles (tokens are never shown)
graylog-cli profiles show [name]       # show a profile; defaults to the active one
graylog-cli profiles use staging       # switch the active profile
graylog-cli profiles rename old new    # rename a profile (follows the active selection)
graylog-cli profiles delete staging    # remove a profile
```

Every command runs against the active profile. Use the global `--profile` flag (or `GRAYLOG_PROFILE` env var) to target another profile for one invocation without switching: `graylog-cli --profile staging search 'level:ERROR'`. `ping` reports which profile it used (`profile`) and which are available (`available_profiles`). Profile names must start with an ASCII letter or digit and may only contain ASCII letters, digits, `.`, `_`, and `-`. Names that differ only by case from an existing profile are rejected.

**Confirm the instance before trusting an empty or odd result.** A profile name is only a label. Run `graylog-cli ping` (or `profiles list`) and check that `graylog_url` is the Graylog that receives logs for the system you are investigating. If two profiles return identical results, they point at the same URL. When the URL is wrong, retry with `--profile <name>`, or ask the user which instance to use. Don't report "no logs" until you have done this.

## Graylog Query Language

The `search`, `aggregate`, and `streams search` commands accept Graylog's Lucene-based query syntax. Understanding the query language is essential for effective use.

### Query Construction Rules

1. **Keywords**: Use directly — `checkout`, `timeout`, `payment`
2. **Level filtering**: Use `level:<=N` to include all levels from 0 (most severe) through N. Example: `level:<=3` matches Emergency, Alert, Critical, and Error
3. **Field-specific**: Use `field:value` syntax — `source:api-gateway`, `facility:cron`
4. **Combining**: Use `AND`, `OR`, `NOT` — `"connection refused" AND level:<=3`
5. **Wildcards**: `message:*timeout*` for substring matches
6. **Grouping**: Parentheses for precedence — `(source:svc-a OR source:svc-b) AND level:<=4`

The level table (syslog severities 0-7) and common query patterns: [references/query-language.md](references/query-language.md).

## Command Reference

### search

Search Graylog messages with optional grouping and automatic pagination.

```bash
graylog-cli search <QUERY> [--time-range 15m] [--since 1h] [--field message] [--field source] \
  [--limit 50] [--offset 0] [--sort timestamp] [--sort-direction desc] [--stream-id <ID>] \
  [--group-by <FIELD>] [--all-pages] [--all-fields] [--format json|table]
```

| Flag               | Values                       | Notes                                                                                                                                                 |
| ------------------ | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--time-range`     | `Ns`, `Nm`, `Nh`, `Nd`, `Nw` | Relative range. Mutually exclusive with `--from`/`--to` and `--since`                                                                                 |
| `--from` / `--to`  | ISO 8601 timestamps          | Absolute range. Both required together. `--from` must be earlier than `--to`                                                                          |
| `--since`          | duration (`1h`, `1h30m`)     | Shorthand absolute range ending now: `--since 1h` expands to `--from <now-1h> --to <now>`. Mutually exclusive with `--time-range` and `--from`/`--to` |
| `--field`          | repeatable                   | Restrict returned fields                                                                                                                              |
| `--all-fields`     | flag (no value)              | Fetch all indexed fields (cached on disk with TTL). Ignored when `--field` is set                                                                     |
| `--limit`          | 1-1000                       | Per-page limit (ignored when `--all-pages` is set)                                                                                                    |
| `--offset`         | non-negative integer         | Pagination offset (ignored when `--all-pages` is set)                                                                                                 |
| `--sort`           | field name                   | Default: `timestamp`                                                                                                                                  |
| `--sort-direction` | `asc`, `desc`                | Default: `desc`                                                                                                                                       |
| `--stream-id`      | repeatable                   | Scope search to specific streams                                                                                                                      |
| `--group-by`       | any indexed field name       | Group results by a field. Adds `grouped_by` and `groups` to output                                                                                    |
| `--all-pages`      | flag (no value)              | Fetch all results beyond the 500-per-page API limit. See caveat below                                                                                 |
| `--format`         | `json` (default), `table`    | Output format. `table` renders an ASCII table of messages directly to stdout                                                                          |

When `--group-by` is set, the output includes a `groups` array where each group has `key` (field value), `count` (number of messages), and `duration_ms` (time span from first to last message in the group). `key` is the field's string value: numeric fields such as `level`, and messages without the field, all land in one `unknown` group, so group on string fields like `correlationId` or `facility`. `duration_ms` is only present when `timestamp` is among the fetched fields. Use `--sort-direction asc` with `--group-by` for chronological grouping. The `--group-by` field is automatically added to the fetched fields, so you do not need to specify it explicitly with `--field`.

When `--all-pages` is set, the CLI automatically paginates through all results. Useful for queries that match more than 500 events. **Caveat:** pagination stops at 10,000 messages. When this limit is reached, a warning is printed to stderr and `metadata.truncated` is set to `true` in the JSON output. If you need more than 10,000 messages, narrow your query or time range.

When `--all-fields` is set and no `--field` flags are provided, the CLI fetches the full list of indexed fields from an on-disk cache (with a configurable TTL) and uses them as the field list. This avoids having to specify `--field` for every field manually. If any `--field` flags are set, `--all-fields` is ignored.

#### Recommended: Fetching errors

Use `search` with `level:<=3` to fetch error-level messages (Emergency, Alert, Critical, Error). Always specify fields to get actionable output:

```bash
graylog-cli search "level:<=3" \
  --field message --field source --field timestamp --field level \
  --field ExceptionType --field correlationId --field checkoutCorrelationId \
  --limit 100 --time-range 1h
```

This is the standard pattern for error investigation. The key fields are:

- `message` — the error description
- `source` — which service/pod threw the error
- `timestamp` — when it happened
- `level` — severity (0–3 for errors)
- `ExceptionType` — the exception class (e.g. `CallbackException`, `TimeoutRejectedException`)
- `correlationId` — use this to trace the request across services
- `checkoutCorrelationId` - use this to trace requests related to a specific checkout order

**Tip:** Combine `level:<=3` with any other filter using `AND` to narrow results. For example, to trace only errors for a specific order: `"checkoutCorrelationId:ouUnoSPk AND level:<=3"`. This avoids flooding results with info/debug logs when tracing a full order timeline.

### aggregate

Run an aggregation query.

```bash
graylog-cli aggregate <QUERY> --aggregation-type <TYPE> --field <FIELD> \
  [--size 10] [--interval 1h] [--time-range 1d] [--since 1h] [--format json|table]
```

| `--aggregation-type`       | Notes                                                  |
| -------------------------- | ------------------------------------------------------ |
| `terms`                    | Top values for a field                                 |
| `date_histogram`           | Requires `--interval`                                  |
| `cardinality`              | Distinct count                                         |
| `stats`                    | Stats over a numeric field. Currently fails, see below |
| `min`, `max`, `avg`, `sum` | Single-metric aggregations. Currently fail, see below  |

`--size` accepts 1-100. `--interval` is required for `date_histogram` and forbidden for all other types.

`stats`, `min`, `max`, `avg` and `sum` fail against `graylog.norce.tech` with `unsupported_endpoint` (exit 4), including on numeric fields such as `Elapsed` (verified 2026-09-25). The CLI reports every failed aggregation as `unsupported_endpoint`, so the code does not tell you the cause. Use `terms`, `date_histogram` and `cardinality`. Output shapes are in [references/output-shapes.md](references/output-shapes.md).

### count-by-level

Count messages grouped by log level. Equivalent to a `terms` aggregation on the `level` field.

```bash
graylog-cli count-by-level --time-range 1h [--since 1h] [--format json|table]
```

Accepts `--time-range` / `--from`/`--to` / `--since`. Use `--format table` for a quick human-readable view.

### streams

Work with Graylog streams.

```bash
graylog-cli streams list
graylog-cli streams show <STREAM_ID>
graylog-cli streams find <NAME>
graylog-cli streams search <STREAM_ID> <QUERY> [--time-range 15m] [--field message] [--limit 50]
graylog-cli streams last-event <STREAM_ID> --time-range 1h
```

- `streams find` searches by name (case-insensitive substring match)
- `streams search` accepts `--time-range`/`--from`/`--to`, `--field` (repeatable), and `--limit` (1-100)
- `streams last-event` accepts `--time-range`/`--from`/`--to`

### system

Inspect Graylog system details.

```bash
graylog-cli system info
```

### fields

List all indexed fields available for querying and filtering.

```bash
graylog-cli fields [--refresh]
```

Returns every field name that Graylog has indexed across all messages. Use this to discover what fields you can pass to `--field`, use in queries (`field:value`), or aggregate on.

| Flag        | Notes                                                                                               |
| ----------- | --------------------------------------------------------------------------------------------------- |
| `--refresh` | Bypass the on-disk cache and fetch fresh fields from Graylog, then update the cache with the result |

Without `--refresh`, results may be served from an on-disk cache to avoid a round-trip on every query. Use `--refresh` when newly indexed fields are not appearing in results.

### ping

Check that Graylog is reachable and credentials are valid.

```bash
graylog-cli ping
```

The response includes `profile` (which profile was used) and `available_profiles` (all configured profiles). See [Profiles](#profiles-multiple-graylog-instances).

### profiles

Manage named Graylog instance profiles. Tokens are never shown in output.

```bash
graylog-cli profiles list
graylog-cli profiles show [name]
graylog-cli profiles use <name>
graylog-cli profiles rename <old> <new>
graylog-cli profiles delete <name>
```

## Investigation Workflows

Recipes with their commands for the usual questions - what's breaking right now, what fields can I query, trace a request through the system, show me all logs for X, is service X healthy, top N values for a field, find a stream and search within it, verify connectivity and auth: [references/investigation-workflows.md](references/investigation-workflows.md). Output is JSON, so pipe through `jq` for filtering.

## Interpreting Output

All runtime output is JSON: success on stdout, errors (`ok: false`, `code`, `message`) on stderr. The shapes of search, grouped search and aggregate results, the `grouping:`/`metric:` row keys and the jq syntax for them are in [references/output-shapes.md](references/output-shapes.md).

## Exit Codes

| Code | Meaning                               |
| :--: | ------------------------------------- |
|  0   | Success                               |
|  1   | Internal error                        |
|  2   | Validation or config error            |
|  3   | Auth error (invalid or expired token) |
|  4   | Not found or unsupported endpoint     |
|  5   | Network or transport error            |

## Safety Rules

- **Never log or print the token.** Use `$GRAYLOG_TOKEN` or a secret manager. Do not paste real tokens into shell history or CI config
- **Runtime command output is JSON.** Pipe through `jq` for filtering. Built-in `--help` and `--version` remain plain text
- **Auth overwrites silently.** Running `graylog-cli auth` again replaces the stored config without confirmation
- **No interactive prompts.** Every command runs to completion or exits with a non-zero code. Safe for CI

## Troubleshooting

**"not configured" error**

Run `graylog-cli auth --url <URL> --token <TOKEN>` first. Check that the config file exists at the expected path (see [One-Time Auth](#one-time-auth)).

**Exit code 3 (auth error)**

The stored token is invalid or expired. Generate a new token in Graylog and re-run `graylog-cli auth`.

**Exit code 5 (network error)**

Graylog is unreachable. Check the URL, network connectivity, and any proxy settings. `graylog-cli ping` is the quickest way to verify reachability.

**Empty results from search or aggregate**

First check the instance: `graylog-cli ping | jq .graylog_url` must be the Graylog for the system you are investigating (see [Profiles](#profiles-multiple-graylog-instances)); switch with `--profile <name>` if not. The timerange may not cover the period you expect. Try a wider range with `--time-range 1d`. Verify the query syntax — remember that `level` is numeric (0–7), not text.

**"interval is only supported when aggregation-type date_histogram is selected"**

Remove `--interval` from non-histogram aggregations, or switch to `--aggregation-type date_histogram`.

**Search returns no matches but logs exist**

The query may be using text-based level names. Use numeric operators: `level:<=3` (not `level:ERROR`). See [Log Levels](references/query-language.md#log-levels-syslog-severity).
