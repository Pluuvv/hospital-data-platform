"""Stress testing and fault-injection error-handling suite for Milestone 5.

Tests failure scenarios safely without corrupting production data in Neon:
1. Source Mati (missing CSV & empty CSV) -> blocked at pre-flight gate.
2. Data Corrupt (missing columns, malformed CSV, unparseable/corrupt rows > threshold) -> quarantined.
3. Database Unreachable -> health check fails cleanly with retries & no data loss.
4. High-Volume Stress Test (55.5k, 100k, 250k rows) -> measures validation + mart aggregation
   throughput (rows/sec), latency, and peak memory footprint.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import tracemalloc
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import psycopg2

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from orchestration.hospital_flow import check_db_health  # noqa: E402
from orchestration.validators import (  # noqa: E402
    DataCorruptionError,
    DataSourceError,
    validate_source_csv,
)

RAW_CSV = PROJECT_ROOT / "data" / "raw" / "healthcare_dataset.csv"
REPORT_OUT = PROJECT_ROOT / "logs" / "stress_and_error_report.json"


def _compute_mart_in_memory(df: pd.DataFrame, capacity: int = 600) -> dict[str, int]:
    """Replicate etl/build_mart.py aggregations in memory for throughput benchmarking."""
    work = df.copy()
    work["tgl_masuk"] = pd.to_datetime(work["Date of Admission"])
    work["tgl_keluar"] = pd.to_datetime(work["Discharge Date"])
    work["bulan"] = work["tgl_masuk"].dt.to_period("M").dt.to_timestamp().dt.date
    work["wait_minutes"] = np.random.default_rng(42).integers(5, 181, size=len(work))
    work["billing_amount"] = pd.to_numeric(work["Billing Amount"], errors="coerce").fillna(0.0)

    kunjungan = (
        work.groupby(["bulan", "Admission Type", "Medical Condition"])
        .size()
        .reset_index(name="jumlah_kunjungan")
    )
    pendapatan = (
        work.groupby(["bulan", "Insurance Provider"])
        .agg(
            total_pendapatan=("billing_amount", "sum"),
            rata_rata_tagihan=("billing_amount", "mean"),
            jumlah_kunjungan=("Name", "count"),
        )
        .reset_index()
    )
    tunggu = (
        work.groupby(["bulan", "Admission Type"])
        .agg(
            jumlah_kunjungan=("Name", "count"),
            total_menit_tunggu=("wait_minutes", "sum"),
        )
        .reset_index()
    )

    idx = pd.date_range(work["tgl_masuk"].min(), work["tgl_keluar"].max())
    masuk = work["tgl_masuk"].value_counts().reindex(idx, fill_value=0)
    keluar = work["tgl_keluar"].value_counts().reindex(idx, fill_value=0)
    dirawat = (masuk - keluar).cumsum()
    okupansi_rows = len(dirawat)

    return {
        "kpi_kunjungan_bulanan": len(kunjungan),
        "kpi_pendapatan_bulanan": len(pendapatan),
        "kpi_waktu_tunggu": len(tunggu),
        "kpi_okupansi_harian": okupansi_rows,
    }


def run_error_handling_tests() -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)

        # 1. Source Mati: file tidak ditemukan
        missing_path = tmp / "non_existent_source.csv"
        try:
            validate_source_csv(missing_path)
            results.append({"scenario": "source_missing", "passed": False, "detail": "Tidak melempar error"})
        except DataSourceError as exc:
            results.append({"scenario": "source_missing", "passed": True, "caught_error": str(exc)})

        # 2. Source Mati: file kosong (0 bytes)
        empty_path = tmp / "empty.csv"
        empty_path.write_text("", encoding="utf-8")
        try:
            validate_source_csv(empty_path)
            results.append({"scenario": "source_empty", "passed": False, "detail": "Tidak melempar error"})
        except DataSourceError as exc:
            results.append({"scenario": "source_empty", "passed": True, "caught_error": str(exc)})

        # 3. Data Corrupt: schema kolom hilang
        bad_schema_path = tmp / "bad_schema.csv"
        bad_schema_path.write_text("Name,Age,Gender\nBudi,30,Male\n", encoding="utf-8")
        try:
            validate_source_csv(bad_schema_path, quarantine_report_path=tmp / "q_schema.json")
            results.append({"scenario": "corrupt_schema", "passed": False, "detail": "Tidak melempar error"})
        except DataCorruptionError as exc:
            results.append({"scenario": "corrupt_schema", "passed": True, "caught_error": str(exc)})

        # 4. Data Corrupt: spike tipe data rusak & tanggal mundur > threshold
        sample_df = pd.read_csv(RAW_CSV, nrows=200, dtype=str)
        sample_df.loc[:49, "Billing Amount"] = "CORRUPT_VALUE"
        sample_df.loc[:49, "Discharge Date"] = "2010-01-01"
        corrupt_rows_path = tmp / "corrupt_rows.csv"
        sample_df.to_csv(corrupt_rows_path, index=False)
        try:
            validate_source_csv(corrupt_rows_path, quarantine_report_path=tmp / "q_rows.json")
            results.append({"scenario": "corrupt_rows_spike", "passed": False, "detail": "Tidak melempar error"})
        except DataCorruptionError as exc:
            results.append({"scenario": "corrupt_rows_spike", "passed": True, "caught_error": str(exc)})

    # 5. Database unreachable / timeout handling
    env_backup = {k: os.environ.get(k) for k in ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASS", "DB_SSLMODE")}
    try:
        os.environ["DB_HOST"] = "127.0.0.1"
        os.environ["DB_PORT"] = "59999"
        os.environ["DB_NAME"] = "hospital_dw"
        os.environ["DB_USER"] = "postgres"
        os.environ["DB_PASS"] = "invalid"
        os.environ["DB_SSLMODE"] = "disable"
        try:
            check_db_health()
            results.append({"scenario": "db_unreachable", "passed": False, "detail": "Tidak melempar error"})
        except psycopg2.OperationalError as exc:
            results.append({"scenario": "db_unreachable", "passed": True, "caught_error": str(exc).strip()})
    finally:
        for k, v in env_backup.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    return results


def run_stress_benchmarks(scales: tuple[int, ...] = (55500, 111000, 277500)) -> list[dict[str, Any]]:
    base_df = pd.read_csv(RAW_CSV)
    benchmarks: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        for target_rows in scales:
            repeats = max(1, (target_rows + len(base_df) - 1) // len(base_df))
            scaled_df = pd.concat([base_df] * repeats, ignore_index=True).iloc[:target_rows]
            scaled_csv = tmp / f"stress_{target_rows}.csv"
            scaled_df.to_csv(scaled_csv, index=False)

            tracemalloc.start()
            t0 = time.perf_counter()
            val_summary = validate_source_csv(scaled_csv, quarantine_report_path=tmp / f"q_{target_rows}.json")
            t1 = time.perf_counter()
            mart_counts = _compute_mart_in_memory(scaled_df)
            t2 = time.perf_counter()
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            total_sec = round(t2 - t0, 3)
            benchmarks.append(
                {
                    "rows": target_rows,
                    "csv_size_mb": round(scaled_csv.stat().st_size / (1024 * 1024), 2),
                    "validate_sec": round(t1 - t0, 3),
                    "mart_transform_sec": round(t2 - t1, 3),
                    "total_sec": total_sec,
                    "throughput_rows_per_sec": round(target_rows / total_sec, 1),
                    "peak_memory_mb": round(peak_bytes / (1024 * 1024), 2),
                    "invalid_ratio": val_summary["invalid_ratio"],
                    "mart_rows": mart_counts,
                }
            )

    return benchmarks


def main() -> None:
    print("=== MILESTONE 5: ERROR HANDLING & STRESS TEST SUITE ===")
    error_results = run_error_handling_tests()
    for item in error_results:
        status = "PASS" if item["passed"] else "FAIL"
        print(f"[{status}] {item['scenario']}: {item.get('caught_error', item.get('detail'))}")

    print("\n=== STRESS TEST BENCHMARK (55.5k -> 277.5k ROWS) ===")
    stress_results = run_stress_benchmarks()
    for b in stress_results:
        print(
            f"Rows={b['rows']:>7} | Size={b['csv_size_mb']:>5} MB | "
            f"Validate={b['validate_sec']}s | Mart={b['mart_transform_sec']}s | "
            f"Throughput={b['throughput_rows_per_sec']:>8} rows/s | PeakRAM={b['peak_memory_mb']} MB"
        )

    REPORT_OUT.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "error_handling_tests": error_results,
        "stress_benchmarks": stress_results,
    }
    REPORT_OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"\nSaved report -> {REPORT_OUT}")

    if not all(r["passed"] for r in error_results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
