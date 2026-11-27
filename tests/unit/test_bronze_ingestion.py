"""Unit tests for Bronze ingestion helpers (hashing, NPI sampling, header validation)."""

from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.cms_part_d.ingest_cms_part_d import is_npi_sampled
from ingestion.common.metadata import compute_row_hash_python
from ingestion.synthea.ingest_synthea import validate_csv_header


def test_row_hash_deterministic_and_excludes_metadata() -> None:
    cols = ["Id", "NAME", "STATE"]
    row_a = {
        "Id": "123",
        "NAME": "Dr. Smith",
        "STATE": "MA",
        "_ingest_ts": "2026-01-01",
        "_batch_id": "b1",
    }
    row_b = {
        "Id": "123",
        "NAME": "Dr. Smith",
        "STATE": "MA",
        "_ingest_ts": "2026-02-02",
        "_batch_id": "b2",
    }
    assert compute_row_hash_python(row_a, cols) == compute_row_hash_python(row_b, cols)

    row_changed = {**row_a, "STATE": "NY"}
    assert compute_row_hash_python(row_a, cols) != compute_row_hash_python(row_changed, cols)


def test_npi_sampling_is_stable_and_bounded() -> None:
    npi = "1003000126"
    first = is_npi_sampled(npi, 0.2)
    for _ in range(10):
        assert is_npi_sampled(npi, 0.2) == first

    assert is_npi_sampled("", 1.0) is False
    assert is_npi_sampled(npi, 1.0) is True
    assert is_npi_sampled(npi, 0.0) is False


def test_validate_csv_header_fails_loudly_on_mismatch(tmp_path: Path) -> None:
    csv_file = tmp_path / "patients.csv"
    csv_file.write_text("Id,FIRST,LAST\n1,Jane,Doe\n", encoding="utf-8")

    validate_csv_header(csv_file, ["Id", "FIRST", "LAST"])

    with pytest.raises(ValueError, match="Header mismatch"):
        validate_csv_header(csv_file, ["Id", "FIRST", "WRONG_COL"])
