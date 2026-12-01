import json
from pathlib import Path

from payments_lakehouse.pipeline import deduplicate_events, latest_transaction_events, run_pipeline

ROOT = Path(__file__).resolve().parents[1]


def test_duplicate_event_id_is_removed_deterministically():
    rows = [
        {"event_id": "E1", "ingested_at": "2025-01-01T00:00:00Z", "amount": 10},
        {"event_id": "E1", "ingested_at": "2025-01-02T00:00:00Z", "amount": 11},
    ]
    unique, duplicates = deduplicate_events(rows)
    assert duplicates == 1
    assert len(unique) == 1
    assert unique[0]["amount"] == 11


def test_latest_transaction_state_uses_version_before_arrival_order():
    rows = [
        {"transaction_id": "T1", "event_version": 2, "event_ts": "2025-01-02", "ingested_at": "2025-01-02"},
        {"transaction_id": "T1", "event_version": 1, "event_ts": "2025-01-01", "ingested_at": "2025-01-03"},
    ]
    latest, superseded = latest_transaction_events(rows)
    assert latest[0]["event_version"] == 2
    assert superseded == 1


def test_end_to_end_replay_late_arrival_and_reconciliation(tmp_path):
    metrics = run_pipeline(ROOT / "data" / "input", tmp_path, "test-run", allowed_lateness_days=2)
    assert metrics["input_events"] == 10
    assert metrics["unique_events"] == 9
    assert metrics["duplicate_event_ids_removed"] == 1
    assert metrics["quarantined_events"] == 1
    assert metrics["valid_events"] == 8
    assert metrics["superseded_transaction_versions"] == 1
    assert metrics["current_transactions"] == 7
    assert metrics["late_current_transactions"] == 3
    assert metrics["matched_chargeback_cases"] == 2
    assert metrics["reconciliation_passed"] is True
    root = tmp_path / "run_id=test-run"
    quarantine = [json.loads(line) for line in (root / "silver" / "quarantine.jsonl").read_text().splitlines()]
    assert quarantine[0]["transaction_id"] == "T005"
    assert "non_positive_amount" in quarantine[0]["quarantine_reasons"]
    late = [json.loads(line) for line in (root / "silver" / "late_arrivals.jsonl").read_text().splitlines()]
    assert {row["transaction_id"] for row in late} == {"T001", "T003", "T006"}
    facts = [json.loads(line) for line in (root / "silver" / "transactions_current.jsonl").read_text().splitlines()]
    assert len(facts) == 7
    assert next(row for row in facts if row["transaction_id"] == "T001")["event_version"] == 2


def test_same_run_id_replay_is_idempotent(tmp_path):
    first = run_pipeline(ROOT / "data" / "input", tmp_path, "stable-run")
    first_gold = (tmp_path / "run_id=stable-run" / "gold" / "daily_merchant_metrics.jsonl").read_text()
    second = run_pipeline(ROOT / "data" / "input", tmp_path, "stable-run")
    second_gold = (tmp_path / "run_id=stable-run" / "gold" / "daily_merchant_metrics.jsonl").read_text()
    assert first == second
    assert first_gold == second_gold
