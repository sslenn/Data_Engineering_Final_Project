"""Fetch World Bank country metadata (JSON API) and macro indicators (bulk CSV API).

Note: World Bank's per-country JSON indicator endpoint intermittently returns HTTP 502
for uncached country/indicator combinations, whereas the official bulk CSV API endpoint
(`/v2/en/indicator/{code}?downloadformat=csv`) returns all countries & years in one call.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from src.ingestion.http_client import fetch_with_retry

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]

WB_HEADERS = {
    "Accept": "*/*",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}


def load_config() -> dict[str, Any]:
    with open(PROJECT_ROOT / "config" / "sources.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["worldbank"]


def _fetch_country_metadata(base_url: str, countries: list[str], fmt: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for iso3 in countries:
        url = f"{base_url}/country/{iso3}?format={fmt}"
        resp = fetch_with_retry(url, headers=WB_HEADERS, timeout=30, max_retries=4)
        payload = resp.json()
        if isinstance(payload, list) and len(payload) >= 2 and payload[1]:
            rows.extend(payload[1])
        time.sleep(0.25)
    return rows


def _fetch_indicator_bulk_csv(
    base_url: str,
    indicator_code: str,
    target_iso3: set[str],
    start_year: int,
    end_year: int,
) -> list[dict[str, Any]]:
    """Download World Bank bulk indicator ZIP/CSV and normalize to tidy indicator dicts."""
    url = f"{base_url}/en/indicator/{indicator_code}?downloadformat=csv"
    resp = fetch_with_retry(url, headers=WB_HEADERS, timeout=60, max_retries=4)

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        data_files = [
            name
            for name in zf.namelist()
            if name.startswith("API_") and name.endswith(".csv")
        ]
        if not data_files:
            raise ValueError(f"No API_*.csv found inside World Bank ZIP for {indicator_code}")
        raw_text = zf.read(data_files[0]).decode("utf-8-sig")

    # Skip the 4 World Bank metadata preamble lines above the header row
    lines = raw_text.splitlines()
    header_idx = next(
        (i for i, line in enumerate(lines) if line.startswith('"Country Name"')),
        4,
    )
    reader = csv.DictReader(lines[header_idx:])

    normalized: list[dict[str, Any]] = []
    for rec in reader:
        iso3 = (rec.get("Country Code") or "").strip().upper()
        if iso3 not in target_iso3:
            continue
        country_name = (rec.get("Country Name") or "").strip()
        indicator_name = (rec.get("Indicator Name") or "").strip()

        for year in range(start_year, end_year + 1):
            raw_val = (rec.get(str(year)) or "").strip()
            val = float(raw_val) if raw_val != "" else None
            normalized.append(
                {
                    "indicator": {"id": indicator_code, "value": indicator_name},
                    "countryiso3code": iso3,
                    "country": {"value": country_name},
                    "date": str(year),
                    "value": val,
                }
            )

    return normalized


def run_worldbank_ingestion(output_dir: Path | None = None) -> dict[str, Path]:
    """Download World Bank metadata & indicator snapshots to data/raw/worldbank/."""
    cfg = load_config()
    base_url = cfg["base_url"].rstrip("/")
    out_dir = output_dir or (PROJECT_ROOT / "data" / "raw" / "worldbank")
    out_dir.mkdir(parents=True, exist_ok=True)

    saved: dict[str, Path] = {}
    fetched_at = datetime.now(timezone.utc).isoformat()
    target_iso3 = {c.upper() for c in cfg["countries"]}
    start_year, end_year = (int(y) for y in str(cfg["date_range"]).split(":", 1))

    # 1. Country metadata (JSON API — reuse existing snapshot if valid to save requests)
    country_path = out_dir / "countries.json"
    if country_path.exists() and country_path.stat().st_size > 100:
        country_rows = json.loads(country_path.read_text(encoding="utf-8"))
        logger.info("Reusing cached %d World Bank countries from %s", len(country_rows), country_path)
    else:
        country_rows = _fetch_country_metadata(base_url, cfg["countries"], cfg["format"])
        country_path.write_text(json.dumps(country_rows, indent=2), encoding="utf-8")
        logger.info("Saved %d World Bank countries to %s", len(country_rows), country_path)
    saved["countries"] = country_path

    # 2. Macro indicators (bulk CSV API — fast, reliable, zero uncached 502s)
    for name, indicator_code in cfg["indicators"].items():
        rows = _fetch_indicator_bulk_csv(
            base_url,
            indicator_code,
            target_iso3,
            start_year,
            end_year,
        )
        ind_path = out_dir / f"{name}.json"
        ind_path.write_text(json.dumps(rows, indent=2), encoding="utf-8")
        saved[name] = ind_path
        logger.info("Saved %d World Bank %s rows to %s", len(rows), name, ind_path)

    manifest = {
        "source": "WORLDBANK",
        "fetched_at": fetched_at,
        "files": {k: str(v.relative_to(PROJECT_ROOT)) for k, v in saved.items()},
    }
    (out_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return saved


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    result = run_worldbank_ingestion()
    for key, path in result.items():
        print(f"worldbank[{key}] -> {path}")
