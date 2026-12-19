"""Fetch World Bank country metadata, CPI inflation, and GDP snapshots."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from src.ingestion.http_client import fetch_with_retry

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_config() -> dict[str, Any]:
    with open(PROJECT_ROOT / "config" / "sources.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["worldbank"]


def _fetch_paginated(url: str, params: dict[str, Any], *, max_pages: int = 1) -> list[dict[str, Any]]:
    """Fetch World Bank v2 JSON records (defaults to page 1, which holds latest 50 years)."""
    all_rows: list[dict[str, Any]] = []
    page = 1

    while True:
        req_params = {**params} if page == 1 else {**params, "page": page}
        resp = fetch_with_retry(
            url,
            params=req_params,
            headers={
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            },
            timeout=30,
        )
        payload = resp.json()
        if not isinstance(payload, list) or len(payload) < 2:
            raise ValueError(f"Unexpected World Bank payload for {resp.url}")

        meta, rows = payload[0], payload[1] or []
        all_rows.extend(rows)

        total_pages = min(int(meta.get("pages", 1)), max_pages)
        if page >= total_pages:
            break
        page += 1

    return all_rows


def run_worldbank_ingestion(output_dir: Path | None = None) -> dict[str, Path]:
    """Download World Bank metadata & indicator JSON snapshots to data/raw/worldbank/."""
    cfg = load_config()
    base_url = cfg["base_url"].rstrip("/")
    out_dir = output_dir or (PROJECT_ROOT / "data" / "raw" / "worldbank")
    out_dir.mkdir(parents=True, exist_ok=True)

    saved: dict[str, Path] = {}
    fetched_at = datetime.now(timezone.utc).isoformat()

    # 1. Country metadata (one country per request avoids World Bank WAF 502s)
    country_rows: list[dict[str, Any]] = []
    for iso3 in cfg["countries"]:
        country_url = f"{base_url}/country/{iso3}"
        country_rows.extend(_fetch_paginated(country_url, {"format": cfg["format"]}))
    country_path = out_dir / "countries.json"
    country_path.write_text(json.dumps(country_rows, indent=2), encoding="utf-8")
    saved["countries"] = country_path
    logger.info("Saved %d World Bank countries to %s", len(country_rows), country_path)

    # 2. Macro indicators (CPI inflation & GDP current USD)
    # Fetch without `date=` query param (World Bank's WAF/origin frequently 502s on uncached date ranges)
    # and filter the target year range locally in Python.
    start_year, end_year = (int(y) for y in str(cfg["date_range"]).split(":", 1))
    for name, indicator_code in cfg["indicators"].items():
        rows: list[dict[str, Any]] = []
        for iso3 in cfg["countries"]:
            ind_url = f"{base_url}/country/{iso3}/indicator/{indicator_code}?format={cfg['format']}"
            fetched = _fetch_paginated(ind_url, {})
            filtered = [
                r
                for r in fetched
                if str(r.get("date", "")).isdigit()
                and start_year <= int(r["date"]) <= end_year
            ]
            rows.extend(filtered)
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
