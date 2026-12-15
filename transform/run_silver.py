"""Phase 3 Silver layer pipeline: cleansing, accounting, FAERS explosion, and SCD2 dimensions."""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from ingestion.common.config import load_pipeline_config
from ingestion.common.logging_utils import get_logger, log_event
from ingestion.common.spark_session import get_spark_session
from transform.scd2_merge import apply_scd2_merge
from transform.silver_cleanse import (
    FAERS_JSON_SCHEMA,
    normalize_drug_col,
    normalize_npi_col,
    normalize_state_col,
    normalize_zip_col,
    split_rejected_and_dedupe,
)

logger = get_logger("silver.pipeline")


def process_synthea_tables(
    spark: SparkSession,
    bronze: str,
    silver: str,
    rejected_base: str,
) -> dict[str, dict[str, int]]:
    accounting: dict[str, dict[str, int]] = {}

    # 1. dim_patient (SCD2, initial effective_from = 1900-01-01)
    patients_raw = spark.read.format("delta").load(f"{bronze}/synthea_patients")
    transitions_raw = spark.read.format("delta").load(f"{bronze}/synthea_payer_transitions")
    w_payer = Window.partitionBy("PATIENT").orderBy(F.col("END_DATE").desc_nulls_last(), F.col("START_DATE").desc())
    latest_payer = (
        transitions_raw.withColumn("_rn", F.row_number().over(w_payer))
        .filter(F.col("_rn") == 1)
        .select(F.col("PATIENT").alias("_p_id"), F.col("PAYER").alias("current_payer_id"))
    )

    p_clean = (
        patients_raw.join(latest_payer, patients_raw["Id"] == latest_payer["_p_id"], "left")
        .drop("_p_id")
        .withColumn("patient_id", F.trim(F.col("Id")))
        .withColumn("birth_date", F.to_date(F.col("BIRTHDATE")))
        .withColumn("death_date", F.to_date(F.col("DEATHDATE")))
        .withColumn("first_name", F.trim(F.col("FIRST")))
        .withColumn("last_name", F.trim(F.col("LAST")))
        .withColumn("marital_status", F.upper(F.trim(F.col("MARITAL"))))
        .withColumn("race", F.upper(F.trim(F.col("RACE"))))
        .withColumn("ethnicity", F.upper(F.trim(F.col("ETHNICITY"))))
        .withColumn("gender", F.upper(F.trim(F.col("GENDER"))))
        .withColumn("address", F.trim(F.col("ADDRESS")))
        .withColumn("city", F.trim(F.col("CITY")))
        .withColumn("state", normalize_state_col(F.col("STATE")))
        .withColumn("county", F.trim(F.col("COUNTY")))
        .withColumn("zip", normalize_zip_col(F.col("ZIP"), F.col("state")))
        .withColumn("effective_from", F.lit("1900-01-01").cast("date"))
    )
    p_valid, p_acc = split_rejected_and_dedupe(
        spark,
        p_clean,
        reject_condition=F.col("patient_id").isNull() | (F.col("patient_id") == ""),
        reject_reason_col=F.lit("null_or_empty_patient_id"),
        dedupe_keys=["patient_id"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="dim_patient",
        rejected_base_path=rejected_base,
    )
    p_acc["null_state_kept"] = p_valid.filter(F.col("state").isNull()).count()
    p_acc["null_zip_kept"] = p_valid.filter(F.col("zip").isNull()).count()
    p_tracked = [
        "birth_date", "death_date", "first_name", "last_name", "marital_status",
        "race", "ethnicity", "gender", "address", "city", "state", "county", "zip",
        "current_payer_id",
    ]
    scd_p = apply_scd2_merge(spark, p_valid, f"{silver}/dim_patient", "patient_id", p_tracked)
    p_acc["scd2_total_rows"] = scd_p["total_after"]
    accounting["dim_patient"] = p_acc

    # 2. dim_provider_clinical (SCD2, initial effective_from = 1900-01-01)
    prov_raw = spark.read.format("delta").load(f"{bronze}/synthea_providers")
    prov_clean = (
        prov_raw.withColumn("provider_id", F.trim(F.col("Id")))
        .withColumn("organization_id", F.trim(F.col("ORGANIZATION")))
        .withColumn("provider_name", F.trim(F.col("NAME")))
        .withColumn("gender", F.upper(F.trim(F.col("GENDER"))))
        .withColumn("specialty", F.upper(F.trim(F.col("SPECIALITY"))))
        .withColumn("address", F.trim(F.col("ADDRESS")))
        .withColumn("city", F.trim(F.col("CITY")))
        .withColumn("state", normalize_state_col(F.col("STATE")))
        .withColumn("zip", normalize_zip_col(F.col("ZIP"), F.col("state")))
        .withColumn("effective_from", F.lit("1900-01-01").cast("date"))
    )
    prov_valid, prov_acc = split_rejected_and_dedupe(
        spark,
        prov_clean,
        reject_condition=F.col("provider_id").isNull() | (F.col("provider_id") == ""),
        reject_reason_col=F.lit("null_or_empty_provider_id"),
        dedupe_keys=["provider_id"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="dim_provider_clinical",
        rejected_base_path=rejected_base,
    )
    prov_acc["null_zip_kept"] = prov_valid.filter(F.col("zip").isNull()).count()
    prov_tracked = ["organization_id", "provider_name", "gender", "specialty", "address", "city", "state", "zip"]
    scd_prov = apply_scd2_merge(
        spark, prov_valid, f"{silver}/dim_provider_clinical", "provider_id", prov_tracked
    )
    prov_acc["scd2_total_rows"] = scd_prov["total_after"]
    accounting["dim_provider_clinical"] = prov_acc

    # 3. Synthea encounters
    enc_raw = spark.read.format("delta").load(f"{bronze}/synthea_encounters")
    enc_clean = (
        enc_raw.withColumn("encounter_id", F.trim(F.col("Id")))
        .withColumn("patient_id", F.trim(F.col("PATIENT")))
        .withColumn("organization_id", F.trim(F.col("ORGANIZATION")))
        .withColumn("provider_id", F.trim(F.col("PROVIDER")))
        .withColumn("payer_id", F.trim(F.col("PAYER")))
        .withColumn("encounter_class", F.upper(F.trim(F.col("ENCOUNTERCLASS"))))
        .withColumn("code", F.trim(F.col("CODE")))
        .withColumn("description", F.trim(F.col("DESCRIPTION")))
        .withColumn("start_ts", F.to_timestamp(F.col("START")))
        .withColumn("stop_ts", F.to_timestamp(F.col("STOP")))
        .withColumn("base_encounter_cost", F.expr("try_cast(BASE_ENCOUNTER_COST as decimal(18,2))"))
        .withColumn("total_claim_cost", F.expr("try_cast(TOTAL_CLAIM_COST as decimal(18,2))"))
        .withColumn("payer_coverage", F.expr("try_cast(PAYER_COVERAGE as decimal(18,2))"))
    )
    enc_valid, enc_acc = split_rejected_and_dedupe(
        spark,
        enc_clean,
        reject_condition=F.col("encounter_id").isNull() | F.col("patient_id").isNull() | F.col("start_ts").isNull(),
        reject_reason_col=F.lit("null_encounter_or_patient_or_start_ts"),
        dedupe_keys=["encounter_id"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="synthea_encounters",
        rejected_base_path=rejected_base,
    )
    enc_valid.write.format("delta").mode("overwrite").save(f"{silver}/synthea_encounters")
    accounting["synthea_encounters"] = enc_acc

    # 4. Synthea claims
    clm_raw = spark.read.format("delta").load(f"{bronze}/synthea_claims")
    clm_clean = (
        clm_raw.withColumn("claim_id", F.trim(F.col("Id")))
        .withColumn("patient_id", F.trim(F.col("PATIENTID")))
        .withColumn("provider_id", F.trim(F.col("PROVIDERID")))
        .withColumn("primary_payer_id", F.trim(F.col("PRIMARYPATIENTINSURANCEID")))
        .withColumn("service_date", F.to_date(F.col("SERVICEDATE")))
        .withColumn("diagnosis_1", F.trim(F.col("DIAGNOSIS1")))
        .withColumn("outstanding_1", F.expr("try_cast(OUTSTANDING1 as decimal(18,2))"))
        .withColumn("outstanding_2", F.expr("try_cast(OUTSTANDING2 as decimal(18,2))"))
        .withColumn("outstanding_p", F.expr("try_cast(OUTSTANDINGP as decimal(18,2))"))
    )
    clm_valid, clm_acc = split_rejected_and_dedupe(
        spark,
        clm_clean,
        reject_condition=F.col("claim_id").isNull() | F.col("patient_id").isNull(),
        reject_reason_col=F.lit("null_claim_or_patient_id"),
        dedupe_keys=["claim_id"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="synthea_claims",
        rejected_base_path=rejected_base,
    )
    clm_valid.write.format("delta").mode("overwrite").save(f"{silver}/synthea_claims")
    accounting["synthea_claims"] = clm_acc

    # 5. Synthea medications (with normalized ingredient)
    med_raw = spark.read.format("delta").load(f"{bronze}/synthea_medications")
    med_clean = (
        med_raw.withColumn("patient_id", F.trim(F.col("PATIENT")))
        .withColumn("payer_id", F.trim(F.col("PAYER")))
        .withColumn("encounter_id", F.trim(F.col("ENCOUNTER")))
        .withColumn("code", F.trim(F.col("CODE")))
        .withColumn("description", F.trim(F.col("DESCRIPTION")))
        .withColumn("drug_ingredient_norm", normalize_drug_col(F.col("DESCRIPTION")))
        .withColumn("start_ts", F.to_timestamp(F.col("START")))
        .withColumn("stop_ts", F.to_timestamp(F.col("STOP")))
        .withColumn("base_cost", F.expr("try_cast(BASE_COST as decimal(18,2))"))
        .withColumn("payer_coverage", F.expr("try_cast(PAYER_COVERAGE as decimal(18,2))"))
        .withColumn("dispenses", F.expr("try_cast(DISPENSES as bigint)"))
        .withColumn("total_cost", F.expr("try_cast(TOTALCOST as decimal(18,2))"))
    )
    med_valid, med_acc = split_rejected_and_dedupe(
        spark,
        med_clean,
        reject_condition=F.col("patient_id").isNull() | F.col("encounter_id").isNull() | F.col("description").isNull(),
        reject_reason_col=F.lit("null_patient_encounter_or_description"),
        dedupe_keys=["patient_id", "encounter_id", "code", "start_ts", "stop_ts", "dispenses", "base_cost"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="synthea_medications",
        rejected_base_path=rejected_base,
    )
    med_valid.write.format("delta").mode("overwrite").save(f"{silver}/synthea_medications")
    accounting["synthea_medications"] = med_acc

    # 6. Synthea conditions, payers, organizations
    cond_raw = spark.read.format("delta").load(f"{bronze}/synthea_conditions")
    cond_clean = (
        cond_raw.withColumn("patient_id", F.trim(F.col("PATIENT")))
        .withColumn("encounter_id", F.trim(F.col("ENCOUNTER")))
        .withColumn("code", F.trim(F.col("CODE")))
        .withColumn("description", F.trim(F.col("DESCRIPTION")))
        .withColumn("start_date", F.to_date(F.col("START")))
        .withColumn("stop_date", F.to_date(F.col("STOP")))
    )
    cond_valid, cond_acc = split_rejected_and_dedupe(
        spark,
        cond_clean,
        reject_condition=F.col("patient_id").isNull() | F.col("code").isNull(),
        reject_reason_col=F.lit("null_patient_or_code"),
        dedupe_keys=["patient_id", "encounter_id", "code", "start_date"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="synthea_conditions",
        rejected_base_path=rejected_base,
    )
    cond_valid.write.format("delta").mode("overwrite").save(f"{silver}/synthea_conditions")
    accounting["synthea_conditions"] = cond_acc

    payers_raw = spark.read.format("delta").load(f"{bronze}/synthea_payers")
    payers_clean = (
        payers_raw.withColumn("payer_id", F.trim(F.col("Id")))
        .withColumn("payer_name", F.trim(F.col("NAME")))
        .withColumn("ownership", F.upper(F.trim(F.col("OWNERSHIP"))))
        .withColumn("state_headquartered", normalize_state_col(F.col("STATE_HEADQUARTERED")))
        .withColumn("revenue", F.expr("try_cast(REVENUE as decimal(18,2))"))
    )
    payers_valid, payers_acc = split_rejected_and_dedupe(
        spark,
        payers_clean,
        reject_condition=F.col("payer_id").isNull() | (F.col("payer_id") == ""),
        reject_reason_col=F.lit("null_payer_id"),
        dedupe_keys=["payer_id"],
        dedupe_order_cols=[F.col("_ingest_ts").desc()],
        table_name="synthea_payers",
        rejected_base_path=rejected_base,
    )
    payers_valid.write.format("delta").mode("overwrite").save(f"{silver}/synthea_payers")
    accounting["synthea_payers"] = payers_acc

    return accounting


def process_cms_tables(
    spark: SparkSession,
    bronze: str,
    silver: str,
    rejected_base: str,
) -> dict[str, dict[str, int]]:
    accounting: dict[str, dict[str, int]] = {}
    cms_raw = spark.read.format("delta").load(f"{bronze}/cms_part_d_prescribers")

    cms_clean = (
        cms_raw.withColumn("npi", normalize_npi_col(F.col("Prscrbr_NPI")))
        .withColumn("last_org_name", F.trim(F.col("Prscrbr_Last_Org_Name")))
        .withColumn("first_name", F.trim(F.col("Prscrbr_First_Name")))
        .withColumn("city", F.upper(F.trim(F.col("Prscrbr_City"))))
        .withColumn("state", normalize_state_col(F.col("Prscrbr_State_Abrvtn")))
        .withColumn("fips", F.trim(F.col("Prscrbr_State_FIPS")))
        .withColumn("prescriber_type", F.upper(F.trim(F.col("Prscrbr_Type"))))
        .withColumn("prescriber_type_src", F.trim(F.col("Prscrbr_Type_Src")))
        .withColumn("brand_name", F.upper(F.trim(F.col("Brnd_Name"))))
        .withColumn("generic_name", F.upper(F.trim(F.col("Gnrc_Name"))))
        .withColumn(
            "drug_ingredient_norm",
            normalize_drug_col(F.coalesce(F.col("Gnrc_Name"), F.col("Brnd_Name"))),
        )
        .withColumn("total_claims", F.expr("try_cast(Tot_Clms as bigint)"))
        .withColumn("total_30day_fills", F.expr("try_cast(Tot_30day_Fills as decimal(18,2))"))
        .withColumn("total_day_supply", F.expr("try_cast(Tot_Day_Suply as bigint)"))
        .withColumn("total_drug_cost", F.expr("try_cast(Tot_Drug_Cst as decimal(18,2))"))
        .withColumn("total_beneficiaries", F.expr("try_cast(Tot_Benes as bigint)"))
        .withColumn("data_year", F.expr("try_cast(data_year as int)"))
    )

    cms_valid, cms_acc = split_rejected_and_dedupe(
        spark,
        cms_clean,
        reject_condition=(
            F.col("npi").isNull()
            | F.col("data_year").isNull()
            | F.col("total_claims").isNull()
            | (F.col("total_claims") < 0)
            | (F.col("total_drug_cost") < 0)
        ),
        reject_reason_col=F.lit("invalid_npi_or_negative_metrics"),
        dedupe_keys=["npi", "brand_name", "generic_name", "data_year"],
        dedupe_order_cols=[F.col("total_claims").desc_nulls_last(), F.col("_ingest_ts").desc()],
        table_name="cms_part_d_prescriptions",
        rejected_base_path=rejected_base,
    )
    cms_acc["null_state_kept"] = cms_valid.filter(F.col("state").isNull()).count()
    cms_valid.write.format("delta").mode("overwrite").save(f"{silver}/cms_part_d_prescriptions")
    accounting["cms_part_d_prescriptions"] = cms_acc

    # dim_prescriber SCD2: collapse to 1 row per (npi, data_year) by highest claim volume, then apply 2022 -> 2023
    prescriber_tracked = [
        "last_org_name", "first_name", "city", "state", "fips", "prescriber_type", "prescriber_type_src"
    ]
    per_attr = cms_valid.groupBy("npi", "data_year", *prescriber_tracked).agg(
        F.sum("total_claims").alias("_attr_claims")
    )
    w_attr = Window.partitionBy("npi", "data_year").orderBy(
        F.col("_attr_claims").desc_nulls_last(),
        *[F.col(c).asc_nulls_last() for c in prescriber_tracked],
    )
    collapsed = (
        per_attr.withColumn("_rn", F.row_number().over(w_attr))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_attr_claims")
    )

    years = [r["data_year"] for r in collapsed.select("data_year").distinct().orderBy("data_year").collect()]
    scd_total = 0
    for yr in years:
        yr_df = collapsed.filter(F.col("data_year") == yr).withColumn(
            "effective_from", F.lit(f"{yr}-01-01").cast("date")
        )
        res = apply_scd2_merge(
            spark, yr_df, f"{silver}/dim_prescriber", "npi", prescriber_tracked
        )
        scd_total = res["total_after"]
        log_event(logger, "Applied dim_prescriber SCD2 year", data_year=yr, **res)

    accounting["dim_prescriber"] = {
        "distinct_npi_year_rows": collapsed.count(),
        "scd2_total_rows": scd_total,
    }
    return accounting


def process_faers_tables(
    spark: SparkSession,
    bronze: str,
    silver: str,
    rejected_base: str,
) -> dict[str, dict[str, int]]:
    accounting: dict[str, dict[str, int]] = {}
    faers_raw = spark.read.format("delta").load(f"{bronze}/openfda_faers_events")

    parsed = faers_raw.withColumn("j", F.from_json(F.col("raw_json"), FAERS_JSON_SCHEMA)).select(
        F.trim(F.col("safetyreportid")).alias("safetyreportid"),
        F.to_date(F.col("receivedate"), "yyyyMMdd").alias("receive_date"),
        F.to_date(F.col("j.receiptdate"), "yyyyMMdd").alias("receipt_date"),
        F.expr("try_cast(j.safetyreportversion as int)").alias("safetyreportversion"),
        F.col("j.serious").alias("serious"),
        F.col("j.seriousnessdeath").alias("seriousness_death"),
        F.col("j.seriousnesshospitalization").alias("seriousness_hospitalization"),
        F.expr("try_cast(j.patient.patientonsetage as double)").alias("patient_age"),
        F.col("j.patient.patientsex").alias("patient_sex"),
        F.col("j.patient.drug").alias("_drugs"),
        F.col("j.patient.reaction").alias("_reactions"),
        F.col("_ingest_ts"),
    )

    # Keep latest version per safetyreportid
    events_latest, events_acc = split_rejected_and_dedupe(
        spark,
        parsed,
        reject_condition=F.col("safetyreportid").isNull() | (F.col("safetyreportid") == ""),
        reject_reason_col=F.lit("null_safetyreportid"),
        dedupe_keys=["safetyreportid"],
        dedupe_order_cols=[
            F.col("safetyreportversion").desc_nulls_last(),
            F.col("receipt_date").desc_nulls_last(),
            F.col("_ingest_ts").desc(),
        ],
        table_name="faers_events",
        rejected_base_path=rejected_base,
    )

    events_out = events_latest.drop("_drugs", "_reactions")
    events_out.write.format("delta").mode("overwrite").save(f"{silver}/faers_events")
    accounting["faers_events"] = events_acc

    drugs_out = (
        events_latest.select("safetyreportid", F.posexplode("_drugs").alias("drug_seq", "d"))
        .select(
            "safetyreportid",
            "drug_seq",
            F.upper(F.trim(F.col("d.medicinalproduct"))).alias("medicinal_product"),
            F.upper(F.trim(F.col("d.openfda.generic_name")[0])).alias("generic_name"),
            F.col("d.drugcharacterization").alias("drug_characterization"),
        )
        .withColumn(
            "drug_ingredient_norm",
            normalize_drug_col(F.coalesce(F.col("generic_name"), F.col("medicinal_product"))),
        )
    )
    drugs_out.write.format("delta").mode("overwrite").save(f"{silver}/faers_drugs")
    accounting["faers_drugs"] = {"output_rows": drugs_out.count()}

    reactions_out = (
        events_latest.select("safetyreportid", F.posexplode("_reactions").alias("reaction_seq", "r"))
        .select(
            "safetyreportid",
            "reaction_seq",
            F.upper(F.trim(F.col("r.reactionmeddrapt"))).alias("reaction_meddrapt"),
            F.col("r.reactionoutcome").alias("reaction_outcome"),
        )
    )
    reactions_out.write.format("delta").mode("overwrite").save(f"{silver}/faers_reactions")
    accounting["faers_reactions"] = {"output_rows": reactions_out.count()}

    return accounting


EXPECTED_NOT_PART_D_KEYWORDS = (
    "ACETAMINOPHEN", "ASPIRIN", "IBUPROFEN", "CISPLATIN", "PACLITAXEL",
    "ETOPOSIDE", "EPOETIN", "INSULIN", "DOCETAXEL", "CARBOPLATIN",
    "HEPARIN", "PROPOFOL", "ONDANSETRON", "DIPHENHYDRAMINE", "LORATADINE",
    "FERROUS", "DEXAMETHASONE", "VANCOMYCIN", "MORPHINE", "MIDAZOLAM",
)


def report_drug_match_rate(spark: SparkSession, silver: str) -> dict[str, object]:
    syn_meds = spark.read.format("delta").load(f"{silver}/synthea_medications").select(
        "description", "drug_ingredient_norm"
    )
    cms_drugs = (
        spark.read.format("delta")
        .load(f"{silver}/cms_part_d_prescriptions")
        .select("drug_ingredient_norm")
        .filter(F.col("drug_ingredient_norm").isNotNull())
        .distinct()
    )

    distinct_syn = syn_meds.filter(F.col("drug_ingredient_norm").isNotNull()).select(
        "drug_ingredient_norm"
    ).distinct()
    total_syn = distinct_syn.count()
    matched_syn = distinct_syn.join(cms_drugs, on="drug_ingredient_norm", how="inner").count()
    distinct_match_rate = round((matched_syn / total_syn) * 100, 2) if total_syn else 0.0

    total_rows = syn_meds.count()
    matched_rows = syn_meds.join(cms_drugs, on="drug_ingredient_norm", how="inner").count()
    weighted_match_rate = round((matched_rows / total_rows) * 100, 2) if total_rows else 0.0

    unmatched_all = (
        syn_meds.join(cms_drugs, on="drug_ingredient_norm", how="left_anti")
        .groupBy("description", "drug_ingredient_norm")
        .count()
        .withColumnRenamed("count", "cnt")
        .orderBy(F.col("cnt").desc())
        .collect()
    )
    expected_not_part_d = []
    fixable_unmatched = []
    for r in unmatched_all:
        norm = r["drug_ingredient_norm"] or ""
        entry = (r["description"], norm, r["cnt"])
        if any(k in norm for k in EXPECTED_NOT_PART_D_KEYWORDS):
            if len(expected_not_part_d) < 10:
                expected_not_part_d.append(entry)
        else:
            if len(fixable_unmatched) < 10:
                fixable_unmatched.append(entry)

    return {
        "distinct_synthea_ingredients": total_syn,
        "matched_to_cms": matched_syn,
        "distinct_match_rate_pct": distinct_match_rate,
        "total_medication_rows": total_rows,
        "matched_medication_rows": matched_rows,
        "weighted_match_rate_pct": weighted_match_rate,
        "expected_not_part_d_top10": expected_not_part_d,
        "fixable_unmatched_top10": fixable_unmatched,
    }


def main() -> None:
    cfg = load_pipeline_config()
    bronze = cfg["storage"]["bronze_bucket"].rstrip("/")
    silver = cfg["storage"]["silver_bucket"].rstrip("/")
    rejected_base = f"{silver}/_rejected"

    spark_cfg = cfg.get("spark", {})
    spark = get_spark_session(
        app_name="silver-cleanse-and-scd2",
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        max_partition_bytes=str(spark_cfg.get("max_partition_bytes", "32m")),
    )

    try:
        syn_acc = process_synthea_tables(spark, bronze, silver, rejected_base)
        cms_acc = process_cms_tables(spark, bronze, silver, rejected_base)
        faers_acc = process_faers_tables(spark, bronze, silver, rejected_base)
        drug_stats = report_drug_match_rate(spark, silver)

        log_event(logger, "Silver Synthea accounting", **syn_acc)
        log_event(logger, "Silver CMS accounting", **cms_acc)
        log_event(logger, "Silver FAERS accounting", **faers_acc)
        log_event(logger, "Synthea-to-CMS drug match report", **drug_stats)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
