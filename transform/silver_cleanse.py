"""Silver cleansing & normalization rules with explicit rejected vs kept-with-null accounting."""

from __future__ import annotations

import re
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# Explicit set of valid 2-letter US state & territory codes
VALID_STATES = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
        "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
        "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
        "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
        "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
        "DC", "PR", "VI", "GU", "AS", "MP",
    }
)

STATE_NAME_TO_CODE = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR",
    "CALIFORNIA": "CA", "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE",
    "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI", "IDAHO": "ID",
    "ILLINOIS": "IL", "INDIANA": "IN", "IOWA": "IA", "KANSAS": "KS",
    "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME", "MARYLAND": "MD",
    "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN", "MISSISSIPPI": "MS",
    "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE", "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY",
    "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK",
    "OREGON": "OR", "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD", "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT",
    "VERMONT": "VT", "VIRGINIA": "VA", "WASHINGTON": "WA", "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI", "WYOMING": "WY", "DISTRICT OF COLUMBIA": "DC",
    "PUERTO RICO": "PR", "VIRGIN ISLANDS": "VI", "GUAM": "GU",
    "AMERICAN SAMOA": "AS", "NORTHERN MARIANA ISLANDS": "MP",
}

# Only these states/territories have valid 5-digit ZIPs starting with '0'
LEADING_ZERO_ZIP_STATES = frozenset({"CT", "MA", "ME", "NH", "NJ", "PR", "RI", "VI", "VT"})

BRAND_TO_GENERIC = {
    "LIPITOR": "ATORVASTATIN",
    "GLUCOPHAGE": "METFORMIN",
    "ZESTRIL": "LISINOPRIL",
    "PRINIVIL": "LISINOPRIL",
    "NORVASC": "AMLODIPINE",
    "PRILOSEC": "OMEPRAZOLE",
    "ZOCOR": "SIMVASTATIN",
    "COZAAR": "LOSARTAN",
    "NEURONTIN": "GABAPENTIN",
    "TOPROL": "METOPROLOL",
    "TOPROL XL": "METOPROLOL",
    "LOPRESSOR": "METOPROLOL",
    "PROAIR": "ALBUTEROL",
    "PROAIR HFA": "ALBUTEROL",
    "VENTOLIN": "ALBUTEROL",
    "VENTOLIN HFA": "ALBUTEROL",
    "ZOLOFT": "SERTRALINE",
    "LASIX": "FUROSEMIDE",
    "FLONASE": "FLUTICASONE",
    "FLOVENT": "FLUTICASONE",
    "CRESTOR": "ROSUVASTATIN",
    "LEXAPRO": "ESCITALOPRAM",
    "SINGULAIR": "MONTELUKAST",
    "PROTONIX": "PANTOPRAZOLE",
    "PLAVIX": "CLOPIDOGREL",
    "TYLENOL": "ACETAMINOPHEN",
    "ADVIL": "IBUPROFEN",
    "MOTRIN": "IBUPROFEN",
    "SYNTHROID": "LEVOTHYROXINE",
    "ELIQUIS": "APIXABAN",
    "JARDIANCE": "EMPAGLIFLOZIN",
}

SALT_WORDS = {
    "HYDROCHLORIDE", "HCL", "SODIUM", "CALCIUM", "POTASSIUM", "TARTRATE",
    "SUCCINATE", "BESYLATE", "MALEATE", "FUMARATE", "MESYLATE", "ACETATE",
    "BROMIDE", "CITRATE", "SULFATE", "PHOSPHATE", "MONOHYDRATE", "DISODIUM",
    "MAGNESIUM", "DIHYDRATE", "VALERATE", "PROPIONATE", "FUROATE", "DIPROPIONATE",
    "TROMETHAMINE", "OLAMINE", "CAMPHORATE", "PAMOATE", "NITRATE", "CHLORIDE",
    "BITARTRATE", "OXIDE",
}

DOSAGE_FORM_RE = re.compile(
    r"\b(\d+(\.\d+)?\s*(MG|MCG|G|ML|L|MEQ|UNT|UNIT|UNITS|HR|ACTUAT|%)(/[A-Z]+)*|"
    r"ORAL|TABLET|CAPSULE|EXTENDED|RELEASE|DELAYED|CHEWABLE|DISINTEGRATING|"
    r"INJECTION|INJECTABLE|SOLUTION|SUSPENSION|INHALATION|INHALER|METERED|DOSE|SPRAY|"
    r"NASAL|TOPICAL|CREAM|OINTMENT|PATCH|TRANSDERMAL|SYSTEM|DRY|POWDER|PREFILLED|"
    r"SYRINGE|PEN|AUTO-INJECTOR|SUBLINGUAL|ABUSE-DETERRENT|ABUSE DETERRENT|"
    r"24 HR|12 HR|72 HR|DR|ER|XR|SR|XL|HFA|ML|HR|ACTUAT)\b",
    re.IGNORECASE,
)

# Deliberate generic/synonym mappings (documented in docs/DECISIONS.md)
INGREDIENT_SYNONYMS = {
    "ALENDRONIC ACID": "ALENDRONATE",
    "VALPROIC ACID": "DIVALPROEX",
    "CEFTRIAXONE": "CEFTRIAXONE",
}


def normalize_state_py(val: str | None) -> str | None:
    """Normalize state/territory to 2-letter code; invalid -> None."""
    if not val:
        return None
    cleaned = val.strip().upper()
    if cleaned in VALID_STATES:
        return cleaned
    return STATE_NAME_TO_CODE.get(cleaned)


def normalize_zip_py(zip_val: str | None, state_code: str | None) -> str | None:
    """Normalize US ZIP to 5 digits; restore missing leading zero only for valid states; invalid -> None."""
    if not zip_val:
        return None
    raw = zip_val.strip()
    if not raw:
        return None
    digits = re.sub(r"[^0-9]", "", raw)
    if not digits:
        return None
    if len(digits) == 9:
        digits = digits[:5]
    elif len(digits) == 4:
        if state_code and state_code.upper() in LEADING_ZERO_ZIP_STATES:
            digits = f"0{digits}"
        else:
            return None
    elif len(digits) != 5:
        return None
    if digits == "00000":
        return None
    return digits


def normalize_npi_py(npi: str | None) -> str | None:
    """Validate 10-digit numeric NPI; invalid -> None."""
    if not npi:
        return None
    cleaned = npi.strip()
    return cleaned if re.fullmatch(r"\d{10}", cleaned) else None


def normalize_drug_ingredient_py(drug_name: str | None) -> str | None:
    """Normalize drug name to canonical active ingredient(s) without forcing unknown matches."""
    if not drug_name:
        return None
    s = drug_name.strip().upper()
    if not s:
        return None

    # Strip leading duration prefixes like "24 HR ", "12 HR ", "72 HR "
    s = re.sub(r"^(72|24|12)\s*HR\s+", "", s)
    # Remove bracketed manufacturer/pack info e.g. [LIPITOR]
    s = re.sub(r"\[([^\]]+)\]", "", s)

    # Split combination drugs only on spaced '/' or ' - ' so 'MG/ML' is never split as an ingredient
    parts = re.split(r"\s+/\s+|\s+-\s+", s)
    normalized_parts: list[str] = []
    for part in parts:
        p = DOSAGE_FORM_RE.sub(" ", part)
        p = re.sub(r"[^A-Z0-9\s]", " ", p)
        tokens = [t for t in p.split() if t and t not in SALT_WORDS and not t.isdigit()]
        if not tokens:
            continue
        candidate = " ".join(tokens)
        candidate = BRAND_TO_GENERIC.get(candidate, candidate)
        # Re-check single-word brand if multi-token didn't match
        if candidate not in BRAND_TO_GENERIC.values() and tokens[0] in BRAND_TO_GENERIC:
            candidate = BRAND_TO_GENERIC[tokens[0]]
        candidate = INGREDIENT_SYNONYMS.get(candidate, candidate)
        normalized_parts.append(candidate)

    if not normalized_parts:
        return None
    # Dedupe & sort combination ingredients canonically
    unique_sorted = sorted(dict.fromkeys(normalized_parts))
    return " / ".join(unique_sorted)


def normalize_state_col(col_expr: Column) -> Column:
    udf_fn = F.udf(normalize_state_py, StringType())
    return udf_fn(col_expr)


def normalize_zip_col(zip_expr: Column, state_expr: Column) -> Column:
    udf_fn = F.udf(normalize_zip_py, StringType())
    return udf_fn(zip_expr, state_expr)


def normalize_npi_col(npi_expr: Column) -> Column:
    udf_fn = F.udf(normalize_npi_py, StringType())
    return udf_fn(npi_expr)


def normalize_drug_col(drug_expr: Column) -> Column:
    udf_fn = F.udf(normalize_drug_ingredient_py, StringType())
    return udf_fn(drug_expr)


def split_rejected_and_dedupe(
    spark: SparkSession,
    df: DataFrame,
    reject_condition: Column,
    reject_reason_col: Column,
    dedupe_keys: list[str],
    dedupe_order_cols: list[Column],
    table_name: str,
    rejected_base_path: str,
) -> tuple[DataFrame, dict[str, int]]:
    """Apply explicit reject rule, persist rejected rows, dedupe good rows, and return exact accounting."""
    input_rows = df.count()
    rejected_df = df.filter(reject_condition).withColumn("_reject_reason", reject_reason_col).withColumn(
        "_rejected_at", F.current_timestamp()
    )
    rejected_rows = rejected_df.count()
    if rejected_rows > 0:
        rejected_df.write.format("delta").mode("overwrite").save(f"{rejected_base_path}/{table_name}")

    valid_df = df.filter(~reject_condition)
    valid_count = input_rows - rejected_rows

    if dedupe_keys:
        w = Window.partitionBy(*[F.col(k) for k in dedupe_keys]).orderBy(*dedupe_order_cols)
        deduped_df = valid_df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
        output_rows = deduped_df.count()
        deduped_rows = valid_count - output_rows
    else:
        deduped_df = valid_df
        output_rows = valid_count
        deduped_rows = 0

    assert input_rows == output_rows + rejected_rows + deduped_rows, (
        f"Accounting mismatch for {table_name}: "
        f"{input_rows} != {output_rows} + {rejected_rows} + {deduped_rows}"
    )

    accounting = {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "rejected_rows": rejected_rows,
        "deduped_rows": deduped_rows,
    }
    return deduped_df, accounting


FAERS_JSON_SCHEMA = StructType(
    [
        StructField("safetyreportversion", StringType(), True),
        StructField("receiptdate", StringType(), True),
        StructField("serious", StringType(), True),
        StructField("seriousnessdeath", StringType(), True),
        StructField("seriousnesshospitalization", StringType(), True),
        StructField(
            "patient",
            StructType(
                [
                    StructField("patientonsetage", StringType(), True),
                    StructField("patientsex", StringType(), True),
                    StructField(
                        "drug",
                        ArrayType(
                            StructType(
                                [
                                    StructField("medicinalproduct", StringType(), True),
                                    StructField("drugcharacterization", StringType(), True),
                                    StructField(
                                        "openfda",
                                        StructType(
                                            [
                                                StructField("generic_name", ArrayType(StringType()), True),
                                            ]
                                        ),
                                        True,
                                    ),
                                ]
                            )
                        ),
                        True,
                    ),
                    StructField(
                        "reaction",
                        ArrayType(
                            StructType(
                                [
                                    StructField("reactionmeddrapt", StringType(), True),
                                    StructField("reactionoutcome", StringType(), True),
                                ]
                            )
                        ),
                        True,
                    ),
                ]
            ),
            True,
        ),
    ]
)
