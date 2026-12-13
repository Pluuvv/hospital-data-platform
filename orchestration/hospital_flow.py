"""End-to-end Prefect orchestration for Hospital Data Pipeline.

Flow:
  Source CSV Validation -> DB Health Check -> Pentaho Staging (Pan)
  -> Pentaho DW Job (Kitchen) -> KPI Mart Build & Looker CSV Export
  -> Data Quality Checks -> Telemetry & Prefect Artifact
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
os.environ.setdefault("PREFECT_HOME", str(PROJECT_ROOT / ".prefect"))

import psycopg2
from dotenv import load_dotenv
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dq_checks_pg import run_dq_checks  # noqa: E402
from etl.build_mart import build_mart  # noqa: E402
from orchestration.validators import validate_source_csv  # noqa: E402

load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_PENTAHO_HOME = Path(os.getenv("PENTAHO_HOME", r"D:\Software\data-integration"))
DEFAULT_RAW_CSV = PROJECT_ROOT / os.getenv("RAW_CSV_PATH", "data/raw/healthcare_dataset.csv")
LOGS_DIR = PROJECT_ROOT / "logs"


def _get_db_params() -> dict[str, str]:
    required = ("DB_HOST", "DB_USER", "DB_PASS")
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise ValueError(
            f"Missing required database env vars: {', '.join(missing)}. "
            "Fill .env before running the pipeline."
        )

    return {
        "DB_HOST": os.environ["DB_HOST"],
        "DB_PORT": os.getenv("DB_PORT", "5432"),
        "DB_NAME": os.getenv("DB_NAME", "neondb"),
        "DB_USER": os.environ["DB_USER"],
        "DB_PASS": os.environ["DB_PASS"],
        "DB_SSLMODE": os.getenv("DB_SSLMODE", "require"),
    }


PENTAHO_MAIN_CLASSES = {
    "Pan": "org.pentaho.di.pan.Pan",
    "Kitchen": "org.pentaho.di.kitchen.Kitchen",
}


def _resolve_pentaho_java() -> Path:
    """Locate the Java runtime that Pentaho uses.

    Pentaho 9.4's Pan.bat/Kitchen.bat wrappers mangle command-line arguments on
    Windows: every ``/param:`` is answered with "Command line option not
    understood" while the process still exits 0, silently loading nothing.
    We bypass the wrappers and call the launcher directly, exactly like
    Spoon.bat does internally.
    """
    java_home = os.getenv("PENTAHO_JAVA_HOME") or os.getenv("JAVA_HOME")
    if java_home:
        candidate = Path(java_home) / "bin" / "java.exe"
        if candidate.exists():
            return candidate

    for pattern in (
        r"C:\Program Files\Eclipse Adoptium\jdk-8*\bin\java.exe",
        r"C:\Program Files\Java\jdk1.8*\bin\java.exe",
        r"C:\Program Files (x86)\Java\jre1.8*\bin\java.exe",
    ):
        matches = sorted(glob.glob(pattern))
        if matches:
            return Path(matches[-1])

    java_on_path = shutil.which("java")
    if java_on_path:
        return Path(java_on_path)

    raise FileNotFoundError(
        "Java executable not found. Set PENTAHO_JAVA_HOME or JAVA_HOME to a Java 8 JDK."
    )


def _run_pentaho_cli(
    executable_name: str,
    target_file: Path,
    log_file: Path,
    params: dict[str, str],
    pentaho_home: Path = DEFAULT_PENTAHO_HOME,
) -> dict[str, Any]:
    """Execute a Pentaho transformation/job through the Java launcher."""
    launcher = pentaho_home / "launcher" / "launcher.jar"
    if not launcher.exists():
        raise FileNotFoundError(f"Pentaho launcher not found: {launcher}")
    if executable_name not in PENTAHO_MAIN_CLASSES:
        raise ValueError(f"Unsupported Pentaho executable: {executable_name}")
    if not target_file.exists():
        raise FileNotFoundError(f"Pentaho artifact not found: {target_file}")

    java_exe = _resolve_pentaho_java()
    log_file.parent.mkdir(parents=True, exist_ok=True)
    if log_file.exists():
        log_file.unlink()

    cmd = [
        str(java_exe),
        "-Xms1024m",
        "-Xmx2048m",
        r"-Djava.library.path=libswt\win64",
        "-jar",
        r"launcher\launcher.jar",
        "-lib",
        r"..\libswt\win64",
        "-main",
        PENTAHO_MAIN_CLASSES[executable_name],
        f"/file:{target_file}",
        "/level:Basic",
        f"/logfile:{log_file}",
    ]
    for key, val in params.items():
        cmd.append(f"/param:{key}={val}")

    start = time.perf_counter()
    proc = subprocess.run(
        cmd,
        cwd=str(pentaho_home),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=900,
    )
    duration = round(time.perf_counter() - start, 2)

    log_text = log_file.read_text(encoding="utf-8", errors="replace") if log_file.exists() else ""
    if proc.returncode != 0 or "Finished!" not in log_text:
        tail = "\n".join((proc.stdout + "\n" + proc.stderr).splitlines()[-25:])
        raise RuntimeError(
            f"Pentaho {executable_name} failed with exit code {proc.returncode} "
            f"(log: {log_file}). Output tail:\n{tail}"
        )

    return {
        "executable": executable_name,
        "target": str(target_file.name),
        "log_file": str(log_file),
        "duration_sec": duration,
        "returncode": proc.returncode,
    }


def _query_scalar(sql: str) -> int:
    """Run a single-value query against the warehouse."""
    db = _get_db_params()
    conn = psycopg2.connect(
        host=db["DB_HOST"],
        port=db["DB_PORT"],
        dbname=db["DB_NAME"],
        user=db["DB_USER"],
        password=db["DB_PASS"],
        sslmode=db["DB_SSLMODE"],
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
            return int(row[0]) if row else 0
    finally:
        conn.close()


@task(name="Pre-flight Source CSV Validation", retries=2, retry_delay_seconds=3)
def task_validate_source(csv_path: str | Path, max_invalid_ratio: float = 0.05) -> dict[str, Any]:
    logger = get_run_logger()
    summary = validate_source_csv(csv_path, max_invalid_ratio=max_invalid_ratio)
    logger.info(
        f"Source CSV valid: {summary['total_rows']} rows, "
        f"negative_billing={summary['negative_billing_rows']}, "
        f"hard_corrupt={summary['hard_corrupt_rows']}"
    )
    return summary


def check_db_health() -> dict[str, Any]:
    """Verify PostgreSQL connectivity, SSL mode, and required DWH schemas."""
    db = _get_db_params()
    start = time.perf_counter()
    conn = psycopg2.connect(
        host=db["DB_HOST"],
        port=db["DB_PORT"],
        dbname=db["DB_NAME"],
        user=db["DB_USER"],
        password=db["DB_PASS"],
        sslmode=db["DB_SSLMODE"],
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), version();")
            dbname, version = cur.fetchone()
            cur.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name IN ('stg', 'dw', 'mart')
                ORDER BY schema_name;
                """
            )
            schemas = [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

    missing_schemas = [s for s in ("stg", "dw", "mart") if s not in schemas]
    if missing_schemas:
        raise RuntimeError(f"Schema database belum lengkap, tidak ditemukan: {missing_schemas}")

    latency_ms = round((time.perf_counter() - start) * 1000, 2)
    return {
        "database": dbname,
        "sslmode": db["DB_SSLMODE"],
        "schemas": schemas,
        "latency_ms": latency_ms,
        "pg_version": version,
    }


@task(name="Database Health Check", retries=3, retry_delay_seconds=5)
def task_check_db_connection() -> dict[str, Any]:
    logger = get_run_logger()
    info = check_db_health()
    logger.info(f"DB connected: {info['database']} (sslmode={info['sslmode']}, latency={info['latency_ms']}ms)")
    return info


@task(name="Pentaho Load Staging (Pan)", retries=1, retry_delay_seconds=5)
def task_run_pentaho_staging(csv_path: str | Path) -> dict[str, Any]:
    logger = get_run_logger()
    params = _get_db_params()
    params["RAW_CSV_PATH"] = str(Path(csv_path).resolve())
    res = _run_pentaho_cli(
        executable_name="Pan",
        target_file=PROJECT_ROOT / "01_load_staging.ktr",
        log_file=LOGS_DIR / "pdi_staging.log",
        params=params,
    )
    raw_rows = _query_scalar("SELECT count(*) FROM stg.healthcare_raw;")
    if raw_rows == 0:
        raise RuntimeError(
            "Staging selesai tanpa error, tetapi stg.healthcare_raw kosong. "
            "Cek logs/pdi_staging.log."
        )
    logger.info(f"Staging selesai dalam {res['duration_sec']}s ({raw_rows} baris)")
    res["rows_loaded"] = raw_rows
    return res


@task(name="Pentaho Load DW Job (Kitchen)", retries=1, retry_delay_seconds=5)
def task_run_pentaho_dw() -> dict[str, Any]:
    logger = get_run_logger()
    params = _get_db_params()
    res = _run_pentaho_cli(
        executable_name="Kitchen",
        target_file=PROJECT_ROOT / "00_main.kjb",
        log_file=LOGS_DIR / "pdi_dw.log",
        params=params,
    )
    fact_rows = _query_scalar("SELECT count(*) FROM dw.fact_kunjungan;")
    if fact_rows == 0:
        raise RuntimeError(
            "DW Job selesai tanpa error, tetapi dw.fact_kunjungan kosong. "
            "Cek logs/pdi_dw.log dan isi stg.healthcare_raw."
        )
    logger.info(f"DW Job selesai dalam {res['duration_sec']}s ({fact_rows} baris fakta)")
    res["fact_rows"] = fact_rows
    return res


@task(name="Build KPI Mart & Looker CSVs", retries=2, retry_delay_seconds=5)
def task_build_mart() -> dict[str, Any]:
    logger = get_run_logger()
    start = time.perf_counter()
    prev_cwd = Path.cwd()
    os.chdir(PROJECT_ROOT)
    try:
        res = build_mart()
    finally:
        os.chdir(prev_cwd)
    res["duration_sec"] = round(time.perf_counter() - start, 2)
    logger.info(f"Mart selesai dalam {res['duration_sec']}s: {res['mart_tables']}")
    return res


@task(name="Data Quality Gate (16 Checks)", retries=1, retry_delay_seconds=3)
def task_run_dq_checks() -> dict[str, Any]:
    logger = get_run_logger()
    start = time.perf_counter()
    exit_code = run_dq_checks()
    duration = round(time.perf_counter() - start, 2)
    if exit_code != 0:
        raise RuntimeError("Data Quality Gate GAGAL! Periksa tabel mart.dq_results atau output log.")
    logger.info(f"Semua 16 DQ checks PASS dalam {duration}s")
    return {"status": "PASS", "checks": 16, "duration_sec": duration}


@task(name="Record Pipeline Telemetry")
def task_record_telemetry(run_summary: dict[str, Any]) -> None:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    telemetry_path = LOGS_DIR / "pipeline_runs.jsonl"
    with telemetry_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(run_summary) + "\n")

    md = (
        f"## Hospital Data Pipeline Run Summary\n\n"
        f"- **Timestamp:** {run_summary['finished_at']}\n"
        f"- **Mode:** `{run_summary['mode']}`\n"
        f"- **Total Duration:** {run_summary['total_duration_sec']}s\n"
        f"- **Source Rows:** {run_summary['source']['total_rows']}\n"
        f"- **DB Latency:** {run_summary['db']['latency_ms']} ms\n"
        f"- **Status:** `{run_summary['status']}`\n"
    )
    create_markdown_artifact(
        key="hospital-pipeline-summary",
        markdown=md,
        description="Summary of end-to-end hospital ETL pipeline execution",
    )


@flow(name="hospital-data-pipeline", log_prints=True)
def hospital_pipeline_flow(
    csv_path: str = str(DEFAULT_RAW_CSV),
    max_invalid_ratio: float = 0.05,
    dry_run: bool = False,
    skip_pentaho: bool = False,
) -> dict[str, Any]:
    """Orchestrate the full Hospital ETL pipeline from raw CSV to validated KPI marts."""
    flow_start = time.perf_counter()
    source_summary = task_validate_source(csv_path=csv_path, max_invalid_ratio=max_invalid_ratio)
    db_summary = task_check_db_connection()

    if dry_run:
        summary = {
            "status": "DRY_RUN_PASS",
            "mode": "dry_run",
            "finished_at": datetime.now().isoformat(timespec="seconds"),
            "total_duration_sec": round(time.perf_counter() - flow_start, 2),
            "source": source_summary,
            "db": db_summary,
        }
        task_record_telemetry(summary)
        return summary

    staging_res = None
    dw_res = None
    if not skip_pentaho:
        staging_res = task_run_pentaho_staging(csv_path=csv_path)
        dw_res = task_run_pentaho_dw()

    mart_res = task_build_mart()
    dq_res = task_run_dq_checks()

    summary = {
        "status": "SUCCESS",
        "mode": "mart_dq_only" if skip_pentaho else "full_e2e",
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "total_duration_sec": round(time.perf_counter() - flow_start, 2),
        "source": source_summary,
        "db": db_summary,
        "pentaho_staging": staging_res,
        "pentaho_dw": dw_res,
        "mart": mart_res,
        "dq": dq_res,
    }
    task_record_telemetry(summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Hospital Data Pipeline Prefect Runner")
    parser.add_argument("--csv", default=str(DEFAULT_RAW_CSV), help="Path to source CSV file")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate source CSV and DB connection without mutating database tables",
    )
    parser.add_argument(
        "--skip-pentaho",
        action="store_true",
        help="Skip Pentaho staging/DW load and run Mart + DQ only",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Serve the Prefect flow with an automated daily cron schedule (02:00 WIB)",
    )
    args = parser.parse_args()

    if args.serve:
        hospital_pipeline_flow.serve(
            name="daily-hospital-etl",
            cron="0 2 * * *",
            tags=["milestone-5", "hospital-dw", "neon"],
        )
    else:
        hospital_pipeline_flow(
            csv_path=args.csv,
            dry_run=args.dry_run,
            skip_pentaho=args.skip_pentaho,
        )


if __name__ == "__main__":
    main()
