"""Fetch BIS CPMI cashless payment statistics and USD FX rates (SDMX API v2)."""

from __future__ import annotations

import csv
import json
import logging
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from src.ingestion.http_client import fetch_with_retry, save_bytes

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_config() -> dict[str, Any]:
    with open(PROJECT_ROOT / "config" / "sources.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["bis"]


def _local_name(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


def parse_sdmx_xml_to_rows(xml_bytes: bytes, *, source_tag: str) -> list[dict[str, str]]:
    """Flatten SDMX StructureSpecificData XML (<Series>/<Obs>) into flat dict rows."""
    root = ET.fromstring(xml_bytes)
    rows: list[dict[str, str]] = []

    for elem in root.iter():
        if _local_name(elem.tag) != "Series":
            continue
        series_attrs = dict(elem.attrib)
        for obs in elem:
            if _local_name(obs.tag) != "Obs":
                continue
            row = {
                "source_flow": source_tag,
                "freq": series_attrs.get("FREQ", ""),
                "rep_cty": series_attrs.get("REP_CTY", ""),
                "measure": series_attrs.get("MEASURE", ""),
                "instrument_type": series_attrs.get("INSTRUMENT_TYPE", ""),
                "table": series_attrs.get("TABLE", ""),
                "currency": series_attrs.get("CURRENCY", ""),
                "unit_measure": series_attrs.get("UNIT_MEASURE", ""),
                "unit_mult": series_attrs.get("UNIT_MULT", "0"),
                "title": series_attrs.get("TITLE", ""),
                "terminal_type": series_attrs.get("TERMINAL_TYPE", ""),
                "card_fct": series_attrs.get("CARD_FCT", ""),
                "time_period": obs.attrib.get("TIME_PERIOD", ""),
                "obs_value": obs.attrib.get("OBS_VALUE", ""),
                "obs_status": obs.attrib.get("OBS_STATUS", ""),
            }
            rows.append(row)

    return rows


def _write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames = list(rows[0].keys())
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def run_bis_ingestion(output_dir: Path | None = None) -> dict[str, Path]:
    """Download BIS WS_CPMI_CASHLESS & WS_XRU XML snapshots and flatten to CSV."""
    cfg = load_config()
    base_url = cfg["base_url"].rstrip("/")
    version = cfg["flow_version"]
    cty_key = "+".join(cfg["countries_iso2"])
    out_dir = output_dir or (PROJECT_ROOT / "data" / "raw" / "bis")
    out_dir.mkdir(parents=True, exist_ok=True)

    params = {
        "startPeriod": cfg["start_period"],
        "endPeriod": cfg["end_period"],
    }
    saved: dict[str, Path] = {}
    fetched_at = datetime.now(timezone.utc).isoformat()

    # 1. CPMI Cashless Payment Statistics (annual volumes, values & cash withdrawals)
    cashless_flow = cfg["cashless_flow"]
    cashless_url = f"{base_url}/{cashless_flow}/{version}/A.{cty_key}"
    resp_cashless = fetch_with_retry(cashless_url, params=params, timeout=60)
    xml_cashless_path = save_bytes(out_dir / "bis_cashless_raw.xml", resp_cashless.content)
    cashless_rows = parse_sdmx_xml_to_rows(resp_cashless.content, source_tag=cashless_flow)
    csv_cashless_path = out_dir / "bis_cashless_raw.csv"
    _write_csv(csv_cashless_path, cashless_rows)
    saved["cashless_xml"] = xml_cashless_path
    saved["cashless_csv"] = csv_cashless_path
    logger.info("Parsed %d BIS cashless rows -> %s", len(cashless_rows), csv_cashless_path)

    # 2. Annual average USD FX rates (for converting non-USD payment values to USD)
    fx_flow = cfg["fx_flow"]
    fx_url = f"{base_url}/{fx_flow}/{version}/A.{cty_key}..A"
    resp_fx = fetch_with_retry(fx_url, params=params, timeout=45)
    xml_fx_path = save_bytes(out_dir / "bis_fx_raw.xml", resp_fx.content)
    fx_rows = parse_sdmx_xml_to_rows(resp_fx.content, source_tag=fx_flow)
    csv_fx_path = out_dir / "bis_fx_raw.csv"
    _write_csv(csv_fx_path, fx_rows)
    saved["fx_xml"] = xml_fx_path
    saved["fx_csv"] = csv_fx_path
    logger.info("Parsed %d BIS FX rows -> %s", len(fx_rows), csv_fx_path)

    manifest = {
        "source": "BIS",
        "fetched_at": fetched_at,
        "cashless_rows": len(cashless_rows),
        "fx_rows": len(fx_rows),
        "files": {k: str(v.relative_to(PROJECT_ROOT)) for k, v in saved.items()},
    }
    (out_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return saved


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    result = run_bis_ingestion()
    for key, path in result.items():
        print(f"bis[{key}] -> {path}")
