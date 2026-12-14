"""Unit tests for openFDA FAERS ingestion (API key, redaction, 429/5xx/404, search_after)."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import pytest

from ingestion.openfda_faers.ingest_faers import (
    compute_date_windows,
    fetch_data_coverage_end,
    fetch_day_window,
    parse_next_link,
    redact_secrets,
    require_api_key,
)


def test_require_api_key_fails_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENFDA_API_KEY", raising=False)
    with pytest.raises(ValueError, match="OPENFDA_API_KEY"):
        require_api_key()

    monkeypatch.setenv("OPENFDA_API_KEY", "secret-key-123")
    assert require_api_key() == "secret-key-123"


def test_api_key_never_appears_in_logs(caplog: pytest.LogCaptureFixture) -> None:
    secret = "SUPER_SECRET_FDA_KEY_999"
    assert secret not in redact_secrets(
        f"https://api.fda.gov/drug/event.json?api_key={secret}&limit=999", secret
    )

    mock_resp = MagicMock()
    mock_resp.status_code = 404
    mock_resp.headers = {}
    mock_session = MagicMock()
    mock_session.get.return_value = mock_resp

    with caplog.at_level(logging.INFO):
        records, api_total = fetch_day_window(
            session=mock_session,
            base_url="https://api.fda.gov/drug/event.json",
            day_str="20240101",
            drugs=["ATORVASTATIN"],
            api_key=secret,
            min_interval_sec=0.0,
        )
    assert records == []
    assert api_total == 0
    assert secret not in caplog.text


def test_429_and_5xx_backoff_then_success() -> None:
    resp_429 = MagicMock(status_code=429, headers={"Retry-After": "0"})
    resp_503 = MagicMock(status_code=503, headers={})
    resp_200 = MagicMock(status_code=200, headers={})
    resp_200.json.return_value = {
        "meta": {"results": {"total": 1}},
        "results": [{"safetyreportid": "1001", "receivedate": "20240101"}],
    }

    mock_session = MagicMock()
    mock_session.get.side_effect = [resp_429, resp_503, resp_200]

    with patch("ingestion.openfda_faers.ingest_faers.time.sleep"):
        records, api_total = fetch_day_window(
            session=mock_session,
            base_url="https://api.fda.gov/drug/event.json",
            day_str="20240101",
            drugs=["ATORVASTATIN"],
            api_key="test-key",
            min_interval_sec=0.0,
            backoff_seconds=0.01,
        )
    assert len(records) == 1
    assert api_total == 1
    assert records[0]["safetyreportid"] == "1001"
    assert mock_session.get.call_count == 3


def test_search_after_link_pagination() -> None:
    next_url = "https://api.fda.gov/drug/event.json?search_after=abc123&limit=999"
    assert parse_next_link(f'<{next_url}>; rel="next"') == next_url
    assert parse_next_link(None) is None

    page1 = MagicMock(status_code=200, headers={"Link": f'<{next_url}>; rel="next"'})
    page1.json.return_value = {
        "meta": {"results": {"total": 2}},
        "results": [{"safetyreportid": "R1", "receivedate": "20240101"}],
    }
    page2 = MagicMock(status_code=200, headers={})
    page2.json.return_value = {
        "meta": {"results": {"total": 2}},
        "results": [{"safetyreportid": "R2", "receivedate": "20240101"}],
    }

    mock_session = MagicMock()
    mock_session.get.side_effect = [page1, page2]

    with patch("ingestion.openfda_faers.ingest_faers.time.sleep"):
        records, api_total = fetch_day_window(
            session=mock_session,
            base_url="https://api.fda.gov/drug/event.json",
            day_str="20240101",
            drugs=["ATORVASTATIN"],
            api_key="test-key",
            min_interval_sec=0.0,
        )
    assert [r["safetyreportid"] for r in records] == ["R1", "R2"]
    assert api_total == 2


def test_compute_date_windows_with_lookback_and_meta_clamp() -> None:
    windows = compute_date_windows(
        last_ingested_date="20240110",
        start_date="20240101",
        end_date="20240112",
        lookback_days=7,
    )
    assert windows[0] == "20240103"
    assert windows[-1] == "20240112"
    assert len(windows) == 10

    # Clamp end_date to actual max receivedate when meta.last_updated is later
    mock_resp = MagicMock(status_code=200, headers={})
    mock_resp.json.return_value = {
        "meta": {"last_updated": "2026-10-28"},
        "results": [{"receivedate": "20260930"}],
    }
    mock_session = MagicMock()
    mock_session.get.return_value = mock_resp
    max_recv, meta_upd = fetch_data_coverage_end(
        session=mock_session,
        base_url="https://api.fda.gov/drug/event.json",
        api_key="test-key",
    )
    assert max_recv == "20260930"
    assert meta_upd == "20261028"
    coverage_cap = min(max_recv, meta_upd)

    clamped = compute_date_windows(
        last_ingested_date=None,
        start_date="20260929",
        end_date="20261028",
        lookback_days=7,
        meta_last_updated=coverage_cap,
    )
    assert clamped == ["20260929", "20260930"]
