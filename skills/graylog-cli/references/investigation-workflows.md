# Investigation workflows

When investigating an issue, follow these patterns. Output is JSON — pipe through `jq` for filtering.

## Contents

- ["What's breaking right now?"](#whats-breaking-right-now)
- ["What fields can I query?"](#what-fields-can-i-query)
- ["Trace a request through the system"](#trace-a-request-through-the-system)
- ["Show me all logs for X"](#show-me-all-logs-for-x)
- ["Is service X healthy?"](#is-service-x-healthy)
- ["What are the top N values for field X?"](#what-are-the-top-n-values-for-field-x)
- ["Find a stream and search within it"](#find-a-stream-and-search-within-it)
- ["Verify connectivity and auth"](#verify-connectivity-and-auth)

## "What's breaking right now?"

Quick snapshot of current errors:

```bash
# Recent errors with full context (recommended starting point)
graylog-cli search "level:<=3" \
  --field message --field source --field timestamp --field level \
  --field ExceptionType --field correlationId \
  --limit 50 --time-range 30m | jq .

# Error distribution by level
graylog-cli count-by-level --time-range 1h | jq .

# Error distribution by source
graylog-cli aggregate "level:<=3" --aggregation-type terms --field source --size 20 --time-range 1h | jq .

# Error distribution by exception type
graylog-cli aggregate "level:<=3" --aggregation-type terms --field ExceptionType --size 20 --time-range 1h | jq .
```

Then drill into specific failing orders:

```bash
# Get affected order IDs from errors
graylog-cli search "level:<=3" --field checkoutCorrelationId --limit 50 --time-range 1h \
  | jq '[.messages[].checkoutCorrelationId | select(. != null and . != "-")] | unique'

# Get error-only events for a specific order (combine level filter with order ID)
graylog-cli search "checkoutCorrelationId:omggXmLy AND level:<=3" \
  --field message --field source --field timestamp --field level --field ExceptionType \
  --all-pages --time-range 2h | jq .

# Get ALL events for a specific order, grouped by correlation ID
graylog-cli search "checkoutCorrelationId:omggXmLy" --all-pages --group-by correlationId \
  --sort-direction asc --time-range 2h | jq .
```

## "What fields can I query?"

```bash
# List all indexed fields
graylog-cli fields | jq .

# Find correlation-related fields
graylog-cli fields | jq '.fields[] | select(test("correlation|checkout|merchant|environment"))'
```

## "Trace a request through the system"

Use `search` with `--group-by` to group events by a correlation field, and `--all-pages` to fetch beyond the 500-per-page API limit:

```bash
# Full timeline for a checkout order, grouped by correlation ID
graylog-cli search "checkoutCorrelationId:omggXmLy" --all-pages --group-by correlationId \
  --sort-direction asc --time-range 2h | jq .

# Just the groups overview (key, count, duration)
graylog-cli search "checkoutCorrelationId:omggXmLy" --all-pages --group-by correlationId \
  --sort-direction asc --time-range 2h | jq '.groups'

# Filter messages for errors within a grouped result
graylog-cli search "checkoutCorrelationId:omggXmLy" --all-pages --group-by correlationId \
  --sort-direction asc --time-range 2h | jq '.messages | map(select(.level <= 3))'

# Group by a custom field (e.g. BasketId)
graylog-cli search "BasketId:140597614" --all-pages --group-by correlationId \
  --sort-direction asc --time-range 4h | jq .

# All errors for a merchant, grouped by order
graylog-cli search "merchant:ppg AND level:<=3" --all-pages --group-by checkoutCorrelationId \
  --sort-direction asc --time-range 1h | jq .
```

## "Show me all logs for X"

Search for a keyword, order ID, request ID, or error message:

```bash
# Simple keyword search
graylog-cli search "checkout" --time-range 1h --limit 50 | jq .

# Scoped to a stream
graylog-cli search "timeout" --stream-id <STREAM_ID> --time-range 15m | jq .

# Specific fields only (smaller output)
graylog-cli search "payment" --field message --field source --field timestamp --limit 50 | jq .

# Fetch all matching events (beyond 500 limit)
graylog-cli search "correlationId:fe165125-90da-4fbb-bf53-33d6dac6c038" --all-pages \
  --sort-direction asc --time-range 2h | jq .
```

## "Is service X healthy?"

Check error rates and patterns for a specific service:

```bash
# All errors from a service
graylog-cli search "source:api-gateway AND level:<=3" --time-range 1h | jq .

# Error count breakdown
graylog-cli aggregate "source:api-gateway AND level:<=3" --aggregation-type terms --field level --time-range 1h | jq .

# Error trend over time
graylog-cli aggregate "source:api-gateway AND level:<=3" --aggregation-type date_histogram --field timestamp --interval 1h --time-range 1d | jq .
```

## "What are the top N values for field X?"

```bash
# Top sources
graylog-cli aggregate "*" --aggregation-type terms --field source --size 10 --time-range 1d | jq .

# Top exception types for errors
graylog-cli aggregate "level:<=3" --aggregation-type terms --field ExceptionType --size 20 --time-range 1h | jq .

# Unique values (cardinality)
graylog-cli aggregate "*" --aggregation-type cardinality --field source --time-range 1h | jq .
```

**Note:** Aggregation on analyzed text fields like `message` will fail (HTTP 400). Use keyword fields like `source`, `level`, `ExceptionType`, `correlationId` instead.

## "Find a stream and search within it"

```bash
# Find by name
graylog-cli streams find "production" | jq .

# Search within the found stream
graylog-cli streams search <STREAM_ID> "error" --time-range 15m --limit 50 | jq .

# Get the last event in a stream
graylog-cli streams last-event <STREAM_ID> --time-range 1h | jq .
```

## "Verify connectivity and auth"

```bash
graylog-cli ping | jq .
graylog-cli system info | jq .
```
