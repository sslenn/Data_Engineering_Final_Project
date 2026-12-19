"""Data quality gates and quarantine writer for PayPulse Stage 2."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
QUARANTINE_DIR = PROJECT_ROOT / "data" / "quarantine"
VALID_CHANNELS = {"Cash", "Card", "Electronic Transfer", "Mobile"}


def write_quarantine_df(
    df: DataFrame,
    *,
    stage_name: str,
    source_name: str,
    reason: str,
    out_dir: Path | None = None,
) -> int:
    """Write rejected rows to data/quarantine/ as JSONL and return count."""
    count = df.count()
    if count == 0:
        return 0

    target_dir = out_dir or QUARANTINE_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = target_dir / f"{source_name.lower()}_{stage_name}_{reason}_{stamp}.jsonl"

    records = [row.asDict(recursive=True) for row in df.collect()]
    with open(out_path, "w", encoding="utf-8") as fh:
        for rec in records:
            rec["_quarantine_reason"] = reason
            rec["_quarantined_at"] = stamp
            fh.write(json.dumps(rec, default=str) + "\n")

    logger.warning(
        "Quarantined %d %s rows (%s) -> %s",
        count,
        source_name,
        reason,
        out_path.name,
    )
    return count


def build_audit_record(
    *,
    stage_name: str,
    source_name: str,
    check_name: str,
    rows_checked: int,
    rows_passed: int,
    rows_rejected: int,
    details: str = "",
) -> dict[str, Any]:
    """Build a structured DQ audit record matching sql/04_audit_tables.sql."""
    if rows_passed == 0 and rows_checked > 0:
        status = "FAIL"
    elif rows_rejected > 0:
        status = "WARN"
    else:
        status = "PASS"

    return {
        "stage_name": stage_name,
        "source_name": source_name,
        "check_name": check_name,
        "rows_checked": int(rows_checked),
        "rows_passed": int(rows_passed),
        "rows_rejected": int(rows_rejected),
        "status": status,
        "details": details,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def save_audit_records(records: list[dict[str, Any]], filename: str = "stage2_dq_audit.json") -> Path:
    """Persist DQ audit records under data/processed/ so Stage 3 loads them to Postgres."""
    out_path = PROJECT_ROOT / "data" / "processed" / filename
    out_path.parent.mkdir(parents=True, exist_ok=True)
    existing: list[dict[str, Any]] = []
    if out_path.exists():
        try:
            existing = json.loads(out_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            existing = []
    # Merge by replacing same (stage_name, source_name, check_name) for idempotency
    keyed = {(r["stage_name"], r["source_name"], r["check_name"]): r for r in existing}
    for r in records:
        keyed[(r["stage_name"], r["source_name"], r["check_name"])] = r
    out_path.write_text(json.dumps(list(keyed.values()), indent=2), encoding="utf-8")
    return out_path
