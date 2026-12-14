# Interpreting output

All runtime output is JSON. Key fields:

**Search results** — `messages` array with `returned` count and `query` echo:

```json
{
  "ok": true,
  "command": "search",
  "query": "checkout AND level:<=3",
  "returned": 42,
  "messages": [...],
  "metadata": {
    "effective_timerange": { "from": "2026-09-25T14:21:39.524Z", "to": "2026-09-25T14:26:39.524Z", "type": "absolute" }
  }
}
```

There is no total hit count. `returned` is the number of messages in this response; `--all-pages` fetches them all, up to the 10,000 cap flagged by `metadata.truncated`. `effective_timerange` is the absolute window the query ran over, which is useful for checking what a relative `--time-range` resolved to.

**Search with `--group-by`** — adds `grouped_by` and `groups` with counts and durations:

```json
{
  "ok": true,
  "command": "search",
  "query": "checkoutCorrelationId:omggXmLy",
  "returned": 2042,
  "messages": [...],
  "grouped_by": "correlationId",
  "groups": [
    { "key": "abc-123", "count": 15, "duration_ms": 3400 },
    { "key": "def-456", "count": 2027, "duration_ms": 1200 }
  ],
  "metadata": { "effective_timerange": { "from": "…", "to": "…", "type": "absolute" } }
}
```

Each group's `duration_ms` is the time span from the first to last message in that group. Use groups for overview, filter `messages` with jq for per-group details.

**Aggregation results** — `rows` array:

```json
{
  "ok": true,
  "command": "aggregate",
  "aggregation_type": "terms",
  "rows": [
    { "grouping: facility": "checkout-order", "metric: count()": 1609 },
    { "grouping: facility": "checkout-norce-adapter", "metric: count()": 618 }
  ],
  "metadata": {
    "effective_timerange": { "from": "…", "to": "…", "type": "absolute" }
  }
}
```

Row keys are `"grouping: <field>"` and `"metric: <series>"`:

| Command                                              | Row shape                                                                         |
| ---------------------------------------------------- | --------------------------------------------------------------------------------- |
| `aggregate --aggregation-type terms --field F`       | `{"grouping: F": "<value>", "metric: count()": N}`                                |
| `aggregate --aggregation-type date_histogram`        | `{"grouping: timestamp": "2026-09-25T14:10:00Z", "metric: count()": N}`           |
| `aggregate --aggregation-type cardinality --field F` | `{"metric: card(F)": N}` (a single row, no grouping key)                          |
| `count-by-level`                                     | `{"grouping: level": "6", "metric: count()": N}`; `aggregation_type` is `"terms"` |

Grouping values are strings even for numeric fields (`"6"` for level 6). The keys contain `: ` and parentheses, so read them in jq with bracket syntax:

```bash
graylog-cli aggregate 'facility:"checkout-order" AND level:<=3' --aggregation-type terms --field merchant --time-range 1d \
  | jq -r '.rows[] | "\(.["grouping: merchant"])\t\(.["metric: count()"])"'
```

**Error responses** — always include `ok: false`, `code`, and `message`:

```json
{
  "ok": false,
  "code": "auth_error",
  "message": "Graylog rejected the supplied credentials"
}
```
