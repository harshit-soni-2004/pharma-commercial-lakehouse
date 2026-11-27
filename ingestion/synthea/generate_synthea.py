"""Download Synthea v3.3.0 JAR (if missing) and generate synthetic EHR CSVs."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import time
from pathlib import Path

import requests

from ingestion.common.config import load_pipeline_config
from ingestion.common.logging_utils import get_logger, log_event

logger = get_logger("synthea.generate")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_synthea_jar(jar_url: str, jar_path: Path) -> str:
    jar_path.parent.mkdir(parents=True, exist_ok=True)
    if not jar_path.exists():
        log_event(logger, "Downloading Synthea JAR", url=jar_url, dest=str(jar_path))
        with requests.get(jar_url, stream=True, timeout=120) as resp:
            resp.raise_for_status()
            tmp_path = jar_path.with_suffix(".jar.tmp")
            with tmp_path.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
            tmp_path.replace(jar_path)
    checksum = sha256_file(jar_path)
    log_event(
        logger,
        "Synthea JAR ready",
        jar_path=str(jar_path),
        size_bytes=jar_path.stat().st_size,
        sha256=checksum,
    )
    return checksum


def main() -> None:
    cfg = load_pipeline_config()["ingestion"]["synthea"]
    jar_url = cfg["jar_url"]
    jar_path = Path(cfg["jar_path"])
    output_dir = Path(cfg["output_dir"])
    patient_count = int(os.environ.get("SYNTHEA_PATIENT_COUNT", cfg["patient_count"]))
    seed = int(os.environ.get("SYNTHEA_SEED", cfg["seed"]))
    java_xmx = os.environ.get("SYNTHEA_JAVA_XMX", cfg["java_xmx"])

    ensure_synthea_jar(jar_url, jar_path)

    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        "java",
        f"-Xmx{java_xmx}",
        "-jar",
        str(jar_path),
        "-p",
        str(patient_count),
        "-s",
        str(seed),
        "--exporter.csv.export=true",
        "--exporter.fhir.export=false",
        "--exporter.hospital.fhir.export=false",
        "--exporter.practitioner.fhir.export=false",
        f"--exporter.baseDirectory={output_dir}",
    ]
    log_event(
        logger,
        "Starting Synthea generation",
        patient_count=patient_count,
        seed=seed,
        java_xmx=java_xmx,
    )
    t0 = time.monotonic()
    subprocess.run(cmd, check=True)
    elapsed = round(time.monotonic() - t0, 2)

    csv_dir = Path(cfg["csv_dir"])
    csv_files = sorted(p.name for p in csv_dir.glob("*.csv"))
    log_event(
        logger,
        "Synthea generation complete",
        elapsed_seconds=elapsed,
        patient_count=patient_count,
        csv_dir=str(csv_dir),
        files=csv_files,
    )


if __name__ == "__main__":
    main()
