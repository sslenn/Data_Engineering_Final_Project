"""Reusable HTTP fetcher with retries, exponential backoff, and logging."""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

import requests

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/130.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}

logger = logging.getLogger(__name__)


def fetch_with_retry(
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 30,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
) -> requests.Response:
    """GET a URL with retry & exponential backoff for transient errors."""
    merged_headers = {**DEFAULT_HEADERS, **(headers or {})}
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(
                url,
                params=params,
                headers=merged_headers,
                timeout=timeout,
            )
            if response.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(
                    f"Transient HTTP {response.status_code} for {response.url}",
                    response=response,
                )
            response.raise_for_status()
            logger.info(
                "Fetched %s (%d bytes, attempt %d)",
                response.url,
                len(response.content),
                attempt,
            )
            return response
        except (requests.RequestException, requests.HTTPError) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            sleep_for = backoff_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Attempt %d/%d failed for %s: %s. Retrying in %.1fs...",
                attempt,
                max_retries,
                url,
                exc,
                sleep_for,
            )
            time.sleep(sleep_for)

    raise RuntimeError(f"Failed to fetch {url} after {max_retries} attempts: {last_error}")


def save_bytes(path: Path, content: bytes) -> Path:
    """Create parent directories and write bytes cleanly."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path
