"""Pre-flight source CSV validation and corruption detection gate."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd


class DataSourceError(RuntimeError):
    """Raised when the upstream data source is missing, unreachable, or empty."""


class DataCorruptionError(ValueError):
    """Raised when the upstream dataset fails schema or data-integrity thresholds."""


EXPECTED_COLUMNS = [
    "Name",
    "Age",
    "Gender",
    "Blood Type",
    "Medical Condition",
    "Date of Admission",
    "Doctor",
    "Hospital",
    "Insurance Provider",
    "Billing Amount",
    "Room Number",
    "Admission Type",
    "Discharge Date",
    "Medication",
    "Test Results",
]

REQUIRED_NON_NULL_COLUMNS = [
    "Name",
    "Medical Condition",
    "Date of Admission",
    "Discharge Date",
    "Admission Type",
    "Insurance Provider",
    "Billing Amount",
]


def _write_quarantine_report(report_path: Path, report: dict[str, Any]) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")


def validate_source_csv(
    csv_path: str | Path,
    max_invalid_ratio: float = 0.05,
    quarantine_report_path: str | Path = "logs/quarantine_report.json",
) -> dict[str, Any]:
    """Validate source CSV availability, schema, and row-level integrity before DB load.

    Acts as a circuit breaker before Pentaho truncates staging or data warehouse tables.
    """
    path = Path(csv_path)
    if not path.exists() or not path.is_file():
        raise DataSourceError(f"Source file tidak ditemukan (source mati): {path}")

    if path.stat().st_size == 0:
        raise DataSourceError(f"Source file kosong (0 bytes): {path}")

    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=True)
    except Exception as exc:
        raise DataCorruptionError(f"Gagal membaca CSV (format corrupt): {exc}") from exc

    missing_cols = [col for col in EXPECTED_COLUMNS if col not in df.columns]
    if missing_cols:
        report = {
            "checked_at": datetime.now().isoformat(timespec="seconds"),
            "source_path": str(path),
            "error_type": "SCHEMA_MISMATCH",
            "missing_columns": missing_cols,
            "found_columns": list(df.columns),
        }
        _write_quarantine_report(Path(quarantine_report_path), report)
        raise DataCorruptionError(f"Schema CSV corrupt, kolom hilang: {missing_cols}")

    total_rows = len(df)
    if total_rows == 0:
        raise DataCorruptionError(f"CSV hanya berisi header tanpa baris data: {path}")

    # Vectorized integrity checks across all rows
    null_required_mask = df[REQUIRED_NON_NULL_COLUMNS].isna().any(axis=1)

    ages = pd.to_numeric(df["Age"], errors="coerce")
    bad_age_mask = ages.isna() | (ages < 0) | (ages > 120)

    billings = pd.to_numeric(df["Billing Amount"], errors="coerce")
    unparseable_billing_mask = billings.isna()
    negative_billing_mask = billings.fillna(0) < 0

    adm_dates = pd.to_datetime(df["Date of Admission"], errors="coerce", format="mixed")
    dis_dates = pd.to_datetime(df["Discharge Date"], errors="coerce", format="mixed")
    bad_date_mask = adm_dates.isna() | dis_dates.isna() | (dis_dates < adm_dates)

    # Note: 108 negative billing rows exist in the clean baseline dataset (filtered in 03_load_fact.ktr)
    hard_corrupt_mask = null_required_mask | bad_age_mask | unparseable_billing_mask | bad_date_mask
    hard_corrupt_count = int(hard_corrupt_mask.sum())
    negative_billing_count = int(negative_billing_mask.sum())
    invalid_ratio = (hard_corrupt_count + negative_billing_count) / total_rows

    summary = {
        "checked_at": datetime.now().isoformat(timespec="seconds"),
        "source_path": str(path),
        "file_size_bytes": path.stat().st_size,
        "total_rows": total_rows,
        "null_required_rows": int(null_required_mask.sum()),
        "bad_age_rows": int(bad_age_mask.sum()),
        "unparseable_billing_rows": int(unparseable_billing_mask.sum()),
        "negative_billing_rows": negative_billing_count,
        "bad_date_rows": int(bad_date_mask.sum()),
        "hard_corrupt_rows": hard_corrupt_count,
        "invalid_ratio": round(invalid_ratio, 6),
        "threshold": max_invalid_ratio,
    }

    if hard_corrupt_count > 0 and (hard_corrupt_count / total_rows) > max_invalid_ratio:
        summary["error_type"] = "CORRUPT_ROW_THRESHOLD_EXCEEDED"
        _write_quarantine_report(Path(quarantine_report_path), summary)
        raise DataCorruptionError(
            f"Data corrupt melebihi ambang batas: {hard_corrupt_count}/{total_rows} baris "
            f"({hard_corrupt_count / total_rows:.2%} > {max_invalid_ratio:.2%})."
        )

    if invalid_ratio > max_invalid_ratio:
        summary["error_type"] = "ANOMALY_THRESHOLD_EXCEEDED"
        _write_quarantine_report(Path(quarantine_report_path), summary)
        raise DataCorruptionError(
            f"Anomali data (corrupt + billing negatif) melebihi ambang batas: "
            f"{invalid_ratio:.2%} > {max_invalid_ratio:.2%}."
        )

    return summary
