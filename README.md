# AWS Payments Event-Time Lakehouse

A senior-level data engineering portfolio project showing replayable payments-event ingestion, event-key de-duplication, transaction state management, watermark-based late-arrival detection, chargeback enrichment, data-quality quarantine, and merchant-level analytics.

> **Portfolio scope:** the local reference pipeline and tests run without AWS credentials. `jobs/glue_payments_lakehouse.py` and `infra/terraform/` provide the AWS Glue/S3 deployment path; the cloud resources have not been deployed to a live AWS account. Sample transactions and chargebacks are synthetic. No real cardholder data is present.

## Architecture

![Payments lakehouse architecture](screenshots/payments_architecture.png)

1. **Landing/Bronze:** append source events to an immutable S3 prefix with a run identifier.
2. **Event controls:** deduplicate by `event_id`, validate required fields and domain rules, and route invalid records to quarantine.
3. **Silver state:** select the highest transaction version, preserving event-time semantics and a replayable record of late arrivals.
4. **Enrichment:** attach chargeback-case counts to current transaction states.
5. **Gold:** create daily merchant/country/currency metrics for transaction volume, gross amount, approval/decline counts, chargebacks, and late arrivals.
6. **Operations:** emit run metrics, reconcile source events, and use Glue/CloudWatch telemetry for job monitoring.

## Repository layout

```text
aws-payments-lakehouse/
├── data/input/                 # Synthetic event JSONL and chargeback CSV
├── data/lakehouse/             # Generated local Bronze/Silver/Gold outputs
├── src/payments_lakehouse/     # Standard-library local reference implementation
├── tests/                      # Automated tests for replay and event-time rules
├── jobs/                       # AWS Glue Spark job
├── infra/terraform/             # S3, Glue Catalog, IAM, CloudWatch, Glue job
└── screenshots/                # Architecture and verified run-result images
```

## Requirements

- Python 3.10 or newer
- Git
- Optional for cloud execution: AWS CLI, Terraform 1.5+, AWS account, and AWS Glue 4.0+

The local reference pipeline uses only the Python standard library. `pytest` is needed only for the test suite.

## Run locally (Windows Command Prompt)

```bat
cd aws-payments-lakehouse
py -m venv .venv
.venv\Scripts\activate
py -m pip install -e ".[test]"
py -m payments_lakehouse --run-id demo-2026-12-01 --allowed-lateness-days 2
py -m pytest -q
```

Alternative without editable install:

```bat
set PYTHONPATH=src
py -m payments_lakehouse --run-id demo-2026-12-01 --allowed-lateness-days 2
py -m pytest -q
```

Expected test result: **4 passed**. Outputs are written to `data/lakehouse/run_id=demo-2026-12-01/`.

![Verified local execution summary](screenshots/payments_run_result.png)

## Verified fixture results

The sample input contains ten physical event rows, including one repeated `event_id`, two versions for one transaction, an invalid negative amount, and delayed events. The tests verify:

| Control / output | Test result |
|---|---:|
| Physical input events | 10 |
| Unique event IDs after de-duplication | 9 |
| Duplicate event IDs removed | 1 |
| Valid events | 8 |
| Quarantined events | 1 |
| Superseded transaction versions | 1 |
| Current transactions | 7 |
| Current transactions marked late | 3 |
| Matched chargeback cases | 2 |
| Gold daily merchant aggregates | 6 |
| Reconciliation | Passed |

Late arrival uses the maximum event date among current valid transactions minus the configured two-day allowance. In this fixture, the watermark date is `2025-01-06`, so current transactions dated before that point are flagged rather than discarded. The invalid negative-amount event is quarantined.

These are deterministic **synthetic-fixture test results**, not production throughput, fraud-detection accuracy, or financial savings claims.

## Data contract and controls

Each JSONL event contains `event_id`, `transaction_id`, `event_version`, `event_type`, `event_ts`, `ingested_at`, `merchant_id`, `country`, `amount`, `currency`, and `status`. Event IDs are idempotency keys; transaction versions define current-state precedence. Accepted events must have valid timestamps, positive amounts, three-character currency codes, two-character country codes, and supported event/status values.

The reconciliation gates are:

- `unique_events = valid_events + quarantined_events`
- `current_transactions = transaction_facts`

See [`docs/data_contract.md`](docs/data_contract.md) and [`docs/runbook.md`](docs/runbook.md).

## Cloud deployment path

1. Configure AWS CLI credentials for a dedicated non-production account and region.
2. Review bucket naming, tags, IAM scope, Glue worker size, log retention, and cost controls in `infra/terraform/`.
3. From `infra/terraform/`, run `terraform init`, `terraform plan`, and only then `terraform apply`.
4. Upload the source event batch and chargeback file to the provisioned S3 bucket using an approved landing convention.
5. Start the Glue job with `SOURCE_PATH`, `CHARGEBACKS_PATH`, `TARGET_PATH`, `RUN_ID`, and `ALLOWED_LATENESS_DAYS` arguments. Pass `s3://<bucket>/...` paths explicitly.
6. Register the curated Parquet outputs in Glue Catalog/Athena, configure CloudWatch alarms, and integrate run status with the upstream scheduler.

**Security design notes:** the Terraform config enables S3 public-access blocking, server-side encryption, versioning, and a dedicated Glue role. Tighten IAM from bucket-wide object access to exact prefixes before production, add KMS encryption and key policies where required, enable Lake Formation governance if needed, and define retention/deletion rules. Synthetic hashed tokens are identifiers only; do not load cardholder data into this demo.

## Resume-ready project entry (use only after reviewing the code)

**Payments Event-Time Lakehouse | AWS S3, AWS Glue, PySpark, Spark SQL, Glue Data Catalog, Terraform, CloudWatch**

- Built a replayable event-time payments pipeline with S3 Bronze/Silver/Gold layers and Glue Spark transformations; deduplicated event IDs and applied transaction-version ordering for recovery-safe processing.
- Implemented schema validation, quarantine, watermark-based late-arrival classification, and chargeback enrichment; tests processed ten sample events, isolated one invalid record, and flagged three late transactions.
- Modeled daily merchant/country analytics for volume, approval/decline counts, and chargeback rates; four automated tests verified seven current transactions, two chargebacks, and 100% fixture reconciliation.

Do not claim a live AWS deployment until you deploy the template and can explain the measured Glue job run, IAM model, and observed cost.
