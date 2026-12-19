"""Parse official Federal Reserve Payments Study (FRPS) Excel workbook into raw CSV."""

from __future__ import annotations

import csv
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import openpyxl
import yaml

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Table 1 column layout: year -> (number_col_idx, value_col_idx, avg_col_idx) 1-based Excel columns
# Verified against FRPS_CY2024_IDR_data.xlsx (Released July 2026):
#   C-E = 2015, F-H = 2018, I-K = 2021, L-N = 2024
YEAR_COLUMNS: dict[int, tuple[int, int, int]] = {
    2015: (3, 4, 5),
    2018: (6, 7, 8),
    2021: (9, 10, 11),
    2024: (12, 13, 14),
}

# Only keep leaf-level / non-overlapping payment rows to prevent double-counting totals
TRACKED_ROWS: dict[int, tuple[str, str]] = {
    12: ("FRB_DEBIT_NONPREPAID", "Debit cards - Non-prepaid"),
    15: ("FRB_PREPAID_GP", "Prepaid cards - General purpose"),
    16: ("FRB_PREPAID_PL", "Prepaid cards - Private label"),
    17: ("FRB_PREPAID_EBT", "Electronic benefits transfer (EBT)"),
    20: ("FRB_CREDIT_GP", "Credit cards - General purpose"),
    21: ("FRB_CREDIT_PL", "Credit cards - Private label"),
    24: ("FRB_ACH_CREDIT", "ACH - Credit transfers"),
    25: ("FRB_ACH_DEBIT", "ACH - Debit transfers"),
    35: ("FRB_CHECK", "Checks"),
    42: ("FRB_ATM_CASH", "ATM cash withdrawals"),
}


def load_config() -> dict[str, Any]:
    with open(PROJECT_ROOT / "config" / "sources.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["frb_excel"]


def _to_float(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    text = str(val).strip().replace(",", "")
    if text in ("", "ND", "-", "—"):
        return None
    if re.match(r"^-?\d+(\.\d+)?$", text):
        return float(text)
    return None


def run_frb_ingestion(output_dir: Path | None = None) -> Path:
    """Unpivot FRPS Table 1 (billions & $ trillions) into normalized raw CSV."""
    cfg = load_config()
    seed_path = PROJECT_ROOT / cfg["seed_dir"] / cfg["idr_filename"]
    if not seed_path.exists():
        raise FileNotFoundError(f"FRPS Excel seed file not found: {seed_path}")

    out_dir = output_dir or (PROJECT_ROOT / "data" / "raw" / "frb")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_csv = out_dir / "frb_payments_raw.csv"

    wb = openpyxl.load_workbook(seed_path, data_only=True)
    ws = wb["Table 1"]

    rows: list[dict[str, Any]] = []
    for row_idx, (raw_code, fallback_label) in TRACKED_ROWS.items():
        raw_label = ws.cell(row=row_idx, column=2).value
        method_name = str(raw_label).strip() if raw_label else fallback_label

        for year, (num_col, val_col, avg_col) in YEAR_COLUMNS.items():
            num_billions = _to_float(ws.cell(row=row_idx, column=num_col).value)
            val_trillions = _to_float(ws.cell(row=row_idx, column=val_col).value)
            avg_usd = _to_float(ws.cell(row=row_idx, column=avg_col).value)

            rows.append(
                {
                    "source_name": cfg["source_name"],
                    "iso3_code": "USA",
                    "year": year,
                    "raw_method_code": raw_code,
                    "method_name": fallback_label,
                    "excel_row_label": method_name,
                    # Store in explicit full units (count & USD)
                    "transaction_volume": (
                        round(num_billions * 1e9, 2) if num_billions is not None else ""
                    ),
                    "transaction_value_usd": (
                        round(val_trillions * 1e12, 2) if val_trillions is not None else ""
                    ),
                    "avg_value_usd": round(avg_usd, 2) if avg_usd is not None else "",
                }
            )

    fieldnames = list(rows[0].keys())
    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    manifest = {
        "source": "FRB",
        "seed_file": str(seed_path.relative_to(PROJECT_ROOT)),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "row_count": len(rows),
        "output_csv": str(out_csv.relative_to(PROJECT_ROOT)),
    }
    (out_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    logger.info("Parsed %d FRB rows from %s -> %s", len(rows), seed_path.name, out_csv)
    return out_csv


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    path = run_frb_ingestion()
    print(f"frb[payments_csv] -> {path}")
