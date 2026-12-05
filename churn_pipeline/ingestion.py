"""Data ingestion: download the public Telco Customer Churn dataset and validate it."""
from __future__ import annotations

import io
from pathlib import Path

import pandas as pd
import requests

from . import config

EXPECTED_COLUMNS = {
    "customerID", "gender", "SeniorCitizen", "Partner", "Dependents", "tenure",
    "PhoneService", "MultipleLines", "InternetService", "OnlineSecurity", "OnlineBackup",
    "DeviceProtection", "TechSupport", "StreamingTV", "StreamingMovies", "Contract",
    "PaperlessBilling", "PaymentMethod", "MonthlyCharges", "TotalCharges", "Churn",
}


def download_dataset(url: str = config.DATASET_URL, dest: Path = config.RAW_DATA_PATH,
                     timeout: int = 60) -> Path:
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(resp.content)
    return dest


def load_raw_data(url: str = config.DATASET_URL, path: Path = config.RAW_DATA_PATH,
                  refresh: bool = False) -> tuple[pd.DataFrame, str]:
    """Load the raw dataset, downloading it if missing (or if refresh=True).

    Falls back to the cached local copy if the download fails. Returns (df, source).
    """
    source = str(path)
    if refresh or not path.exists():
        try:
            download_dataset(url, path)
            source = url
        except requests.RequestException:
            if not path.exists():
                raise
    df = pd.read_csv(path)
    return df, source


def validate_raw_data(df: pd.DataFrame, min_records: int = config.MIN_RECORDS) -> dict:
    missing_cols = sorted(EXPECTED_COLUMNS - set(df.columns))
    if missing_cols:
        raise ValueError(f"Dataset is missing expected columns: {missing_cols}")
    if len(df) < min_records:
        raise ValueError(f"Dataset has {len(df)} rows; at least {min_records} required")
    return {
        "rows": int(df.shape[0]),
        "columns": int(df.shape[1]),
        "duplicate_ids": int(df[config.ID_COLUMN].duplicated().sum()),
        "memory_kb": round(float(df.memory_usage(deep=True).sum()) / 1024, 1),
    }


def read_csv_bytes(content: bytes) -> pd.DataFrame:
    return pd.read_csv(io.BytesIO(content))
