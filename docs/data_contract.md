# Event data contract and quality rules

## Transaction event schema

| Field | Meaning | Rule |
|---|---|---|
| `event_id` | Source event idempotency key | Required; exact duplicates are removed |
| `transaction_id` | Payment transaction business key | Required |
| `event_version` | Source ordering/version | Required integer; highest valid version is current |
| `event_type` | AUTH, CAPTURE, REVERSAL | Enumerated |
| `event_ts` | Business event time | Required ISO-8601 timestamp; drives event-date partitioning |
| `ingested_at` | Platform arrival time | Required; used as event tie-breaker and for late-arrival diagnosis |
| `merchant_id` | Merchant business identifier | Required |
| `country` | Country code | Two characters in the reference validation |
| `amount` | Transaction amount | Positive numeric value |
| `currency` | ISO-style currency code | Three characters in the reference validation |
| `status` | APPROVED, DECLINED, REVERSED | Enumerated |

## Late-arrival rule

`watermark_date = max(current event_date) - allowed_lateness_days`

Current transactions with `event_date < watermark_date` are retained and flagged in Silver. They are not discarded; downstream consumers can decide whether to restate historical aggregates.

## Reconciliation

The local pipeline checks both `unique_events = valid_events + quarantined_events` and `current_transactions = transaction_facts`. The Glue job emits run metrics and fails if the event-level validation reconciliation does not pass.

## Production considerations

A real payments platform must define source ordering guarantees, replay windows, transaction lifecycle semantics, event-time watermark behavior, deduplication retention, currency conversion policy, chargeback lifecycle rules, privacy classification, and access controls with upstream and risk stakeholders.
