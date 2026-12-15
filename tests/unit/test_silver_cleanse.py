"""Unit tests for Phase 3 Silver cleansing & normalization rules."""

from __future__ import annotations

from transform.silver_cleanse import (
    normalize_drug_ingredient_py,
    normalize_npi_py,
    normalize_state_py,
    normalize_zip_py,
)


def test_zip_normalization_and_leading_zero_rules() -> None:
    # Valid 5-digit & ZIP+4
    assert normalize_zip_py("10001", "NY") == "10001"
    assert normalize_zip_py("02139-4307", "MA") == "02139"

    # 4-digit leading-zero restoration ONLY for valid states (CT, MA, ME, NH, NJ, PR, RI, VI, VT)
    assert normalize_zip_py("2139", "MA") == "02139"
    assert normalize_zip_py("7030", "NJ") == "07030"
    assert normalize_zip_py("2139", "TX") is None
    assert normalize_zip_py("2139", None) is None

    # Never 00000; invalid -> None
    assert normalize_zip_py("00000", "MA") is None
    assert normalize_zip_py("0000", "MA") is None
    assert normalize_zip_py("ABCDE", "MA") is None
    assert normalize_zip_py("", "MA") is None
    assert normalize_zip_py(None, "MA") is None


def test_state_validation_explicit_set() -> None:
    assert normalize_state_py("ma") == "MA"
    assert normalize_state_py("Massachusetts") == "MA"
    assert normalize_state_py("PR") == "PR"
    assert normalize_state_py("DC") == "DC"
    assert normalize_state_py("XX") is None
    assert normalize_state_py("ZZ") is None
    assert normalize_state_py("") is None


def test_npi_validation() -> None:
    assert normalize_npi_py("1003000126") == "1003000126"
    assert normalize_npi_py(" 1003000126 ") == "1003000126"
    assert normalize_npi_py("12345") is None
    assert normalize_npi_py("100300012A") is None
    assert normalize_npi_py(None) is None


def test_drug_ingredient_normalization() -> None:
    assert (
        normalize_drug_ingredient_py("24 HR Metformin Hydrochloride 500 MG Extended Release Oral Tablet")
        == "METFORMIN"
    )
    assert normalize_drug_ingredient_py("Lipitor 20 MG Oral Tablet") == "ATORVASTATIN"
    assert (
        normalize_drug_ingredient_py("Lisinopril 10 MG / Hydrochlorothiazide 12.5 MG Oral Tablet")
        == "HYDROCHLOROTHIAZIDE / LISINOPRIL"
    )
    assert normalize_drug_ingredient_py("10 ML Furosemide 10 MG/ML Injection") == "FUROSEMIDE"
    assert (
        normalize_drug_ingredient_py(
            "120 ACTUAT fluticasone propionate 0.044 MG/ACTUAT Metered Dose Inhaler [Flovent]"
        )
        == "FLUTICASONE"
    )
    assert normalize_drug_ingredient_py("Alendronic acid 10 MG Oral Tablet") == "ALENDRONATE"
    assert (
        normalize_drug_ingredient_py("buprenorphine 2 MG / naloxone 0.5 MG Sublingual Tablet")
        == "BUPRENORPHINE / NALOXONE"
    )
    assert normalize_drug_ingredient_py(None) is None
