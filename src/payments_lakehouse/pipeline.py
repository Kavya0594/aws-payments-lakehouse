"""Local reference implementation of a replayable AWS payments lakehouse.

Standard-library only: reviewers can execute the complete quality, late-arrival,
chargeback, and reconciliation flow without AWS credentials. The cloud job is in
jobs/glue_payments_lakehouse.py.
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

ALLOWED_EVENT_TYPES = {"AUTH", "CAPTURE", "REVERSAL"}
ALLOWED_STATUSES = {"APPROVED", "DECLINED", "REVERSED"}


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows = []
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Invalid JSON on line {line_number} of {path}: {exc}") from exc
    return rows


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True, default=str) + "\n")


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def deduplicate_events(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    by_id: dict[str, dict[str, Any]] = {}
    duplicates = 0
    for row in rows:
        event_id = str(row.get("event_id", ""))
        if event_id in by_id:
            duplicates += 1
            old = by_id[event_id]
            old_rank = (str(old.get("ingested_at", "")), json.dumps(old, sort_keys=True))
            new_rank = (str(row.get("ingested_at", "")), json.dumps(row, sort_keys=True))
            if new_rank > old_rank:
                by_id[event_id] = row
        else:
            by_id[event_id] = row
    return list(by_id.values()), duplicates


def validate_event(row: dict[str, Any]) -> list[str]:
    required = ("event_id", "transaction_id", "event_version", "event_type", "event_ts", "ingested_at", "merchant_id", "country", "amount", "currency", "status")
    reasons = [f"missing_{field}" for field in required if row.get(field) in (None, "")]
    if reasons:
        return reasons
    try:
        datetime.fromisoformat(str(row["event_ts"]).replace("Z", "+00:00"))
    except ValueError:
        reasons.append("invalid_event_timestamp")
    try:
        if float(row["amount"]) <= 0:
            reasons.append("non_positive_amount")
    except (ValueError, TypeError):
        reasons.append("invalid_amount")
    if str(row["event_type"]).upper() not in ALLOWED_EVENT_TYPES:
        reasons.append("unsupported_event_type")
    if str(row["status"]).upper() not in ALLOWED_STATUSES:
        reasons.append("unsupported_transaction_status")
    if len(str(row["currency"])) != 3:
        reasons.append("invalid_currency_code")
    if len(str(row["country"])) != 2:
        reasons.append("invalid_country_code")
    return reasons


def latest_transaction_events(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        transaction_id = str(row["transaction_id"])
        current = latest.get(transaction_id)
        rank = (int(row["event_version"]), str(row["event_ts"]), str(row["ingested_at"]))
        current_rank = (int(current["event_version"]), str(current["event_ts"]), str(current["ingested_at"])) if current else None
        if current is None or rank > current_rank:
            latest[transaction_id] = row
    superseded = len(rows) - len(latest)
    return list(latest.values()), superseded


def run_pipeline(input_dir: Path, output_dir: Path, run_id: str, allowed_lateness_days: int = 2) -> dict[str, Any]:
    raw_events = read_jsonl(input_dir / "transaction_events.jsonl")
    chargebacks = read_csv(input_dir / "chargebacks.csv")
    unique_events, duplicate_count = deduplicate_events(raw_events)

    accepted_events: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    for event in unique_events:
        reasons = validate_event(event)
        if reasons:
            quarantine.append({**event, "quarantine_reasons": reasons})
        else:
            normalized = dict(event)
            normalized["event_version"] = int(event["event_version"])
            normalized["amount"] = round(float(event["amount"]), 2)
            normalized["event_type"] = str(event["event_type"]).upper()
            normalized["status"] = str(event["status"]).upper()
            normalized["event_date"] = str(event["event_ts"])[:10]
            accepted_events.append(normalized)

    current_events, superseded_versions = latest_transaction_events(accepted_events)
    if current_events:
        max_event_date = max(date.fromisoformat(row["event_date"]) for row in current_events)
        watermark_date = max_event_date - timedelta(days=allowed_lateness_days)
    else:
        watermark_date = date.min
    late_rows = []
    current_with_late_flag = []
    for row in current_events:
        is_late = date.fromisoformat(row["event_date"]) < watermark_date
        current_with_late_flag.append({**row, "late_arrival": is_late})
        if is_late:
            late_rows.append({**row, "late_arrival": True})

    chargeback_by_txn: dict[str, list[dict[str, str]]] = defaultdict(list)
    for case in chargebacks:
        chargeback_by_txn[case["transaction_id"]].append(case)

    transaction_facts: list[dict[str, Any]] = []
    for row in current_with_late_flag:
        cases = chargeback_by_txn.get(str(row["transaction_id"]), [])
        transaction_facts.append({
            "transaction_id": row["transaction_id"],
            "event_id": row["event_id"],
            "merchant_id": row["merchant_id"],
            "country": row["country"],
            "event_date": row["event_date"],
            "event_version": row["event_version"],
            "amount": row["amount"],
            "currency": row["currency"],
            "status": row["status"],
            "late_arrival": row["late_arrival"],
            "chargeback_count": len(cases),
        })

    aggregates: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for fact in transaction_facts:
        key = (fact["event_date"], fact["merchant_id"], fact["country"], fact["currency"])
        bucket = aggregates.setdefault(key, {
            "event_date": key[0], "merchant_id": key[1], "country": key[2], "currency": key[3],
            "transaction_count": 0, "gross_amount": 0.0, "approved_count": 0,
            "declined_count": 0, "chargeback_count": 0, "late_arrival_count": 0,
        })
        bucket["transaction_count"] += 1
        bucket["gross_amount"] += fact["amount"]
        bucket["approved_count"] += int(fact["status"] == "APPROVED")
        bucket["declined_count"] += int(fact["status"] == "DECLINED")
        bucket["chargeback_count"] += fact["chargeback_count"]
        bucket["late_arrival_count"] += int(fact["late_arrival"])
    gold_rows = []
    for row in aggregates.values():
        row["gross_amount"] = round(row["gross_amount"], 2)
        row["chargeback_rate"] = round(row["chargeback_count"] / row["transaction_count"], 4) if row["transaction_count"] else 0.0
        gold_rows.append(row)
    gold_rows.sort(key=lambda r: (r["event_date"], r["merchant_id"], r["country"], r["currency"]))

    reconciliation_passed = len(current_events) == len(transaction_facts) and len(unique_events) == len(accepted_events) + len(quarantine)
    metrics = {
        "project": "aws-payments-lakehouse",
        "run_id": run_id,
        "input_events": len(raw_events),
        "unique_events": len(unique_events),
        "duplicate_event_ids_removed": duplicate_count,
        "quarantined_events": len(quarantine),
        "valid_events": len(accepted_events),
        "superseded_transaction_versions": superseded_versions,
        "current_transactions": len(current_events),
        "late_current_transactions": len(late_rows),
        "matched_chargeback_cases": sum(len(chargeback_by_txn.get(str(row["transaction_id"]), [])) for row in current_events),
        "gold_aggregate_rows": len(gold_rows),
        "reconciliation_passed": reconciliation_passed,
        "reconciliation_rule": "unique_events = valid_events + quarantined_events; current_transactions = transaction_facts",
        "allowed_lateness_days": allowed_lateness_days,
        "event_time_watermark_date": watermark_date.isoformat(),
    }
    if not reconciliation_passed:
        raise RuntimeError("Payments reconciliation failed")

    run_root = output_dir / f"run_id={run_id}"
    if run_root.exists():
        shutil.rmtree(run_root)
    write_jsonl(run_root / "bronze/transaction_events.jsonl", raw_events)
    write_jsonl(run_root / "silver/transactions_current.jsonl", transaction_facts)
    write_jsonl(run_root / "silver/quarantine.jsonl", quarantine)
    write_jsonl(run_root / "silver/late_arrivals.jsonl", late_rows)
    write_jsonl(run_root / "gold/daily_merchant_metrics.jsonl", gold_rows)
    write_json(run_root / "audit/reconciliation.json", metrics)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local AWS payments lakehouse reference pipeline")
    parser.add_argument("--input", type=Path, default=Path("data/input"))
    parser.add_argument("--output", type=Path, default=Path("data/lakehouse"))
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--allowed-lateness-days", type=int, default=2)
    args = parser.parse_args()
    metrics = run_pipeline(args.input, args.output, args.run_id, args.allowed_lateness_days)
    print(json.dumps(metrics, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
