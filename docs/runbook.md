# Operational runbook

## Local run

```bat
set PYTHONPATH=src
py -m payments_lakehouse --run-id <unique-run-id> --allowed-lateness-days 2
py -m pytest -q
```

## Output locations

- `bronze/transaction_events.jsonl`: immutable event feed for the run.
- `silver/transactions_current.jsonl`: latest valid transaction state enriched with chargeback count.
- `silver/quarantine.jsonl`: invalid events with reason codes.
- `silver/late_arrivals.jsonl`: current states outside the event-time allowance.
- `gold/daily_merchant_metrics.jsonl`: daily merchant/country/currency aggregates.
- `audit/reconciliation.json`: run counters, watermark, and reconciliation status.

## Failure triage

1. Check the audit JSON and confirm reconciliation passed.
2. Group quarantine reasons and verify source schema, timestamps, amount scale, currency, and status codes.
3. Inspect `event_id`, `transaction_id`, and `event_version` for producer retry or ordering issues.
4. Review late-arrival files and the configured watermark before restating date partitions.
5. Reprocess by a new `run_id`; retain the original Bronze event set for audit. Same run IDs overwrite local demo outputs deterministically.

## Production readiness checklist

Add source schema evolution contracts, transactional output commits, replay manifests, idempotent partition replacement, event-time monitoring, S3 lifecycle/retention policy, KMS key management, prefix-scoped IAM, CloudWatch alarms, Glue job cost controls, Glue Catalog/Athena validation, and runbooks for historical restatement.
