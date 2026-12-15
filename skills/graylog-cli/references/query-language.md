# Graylog query language

## Log Levels (Syslog Severity)

Graylog stores `level` as a **numeric** field (0–7):

| Level | Severity      | Meaning                 |
| :---: | ------------- | ----------------------- |
|   0   | Emergency     | System unusable         |
|   1   | Alert         | Immediate action needed |
|   2   | Critical      | Critical condition      |
|   3   | Error         | Error condition         |
|   4   | Warning       | Warning condition       |
|   5   | Notice        | Normal but notable      |
|   6   | Informational | Informational           |
|   7   | Debug         | Debug messages          |

## Common Query Patterns

```bash
# Errors and above for a specific service
"source:payment-service AND level:<=3"

# Specific keyword with warning level and below
"checkout AND level:<=4"

# Exclude debug noise
"* AND NOT level:7"

# Match any message (wildcard)
"*"
```
