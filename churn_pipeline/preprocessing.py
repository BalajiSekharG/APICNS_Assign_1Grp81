"""Data pre-processing (activity 1.3): summary stats, missing values, imputation,
data types and normalization."""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.preprocessing import MinMaxScaler, StandardScaler

from . import config


def clean_raw_data(df: pd.DataFrame) -> pd.DataFrame:
    """Fix raw-data quirks: TotalCharges is stored as text with blank strings for new
    customers, so it is coerced to numeric (blanks become NaN for later imputation)."""
    out = df.copy()
    out.columns = [c.strip() for c in out.columns]
    for col in out.select_dtypes(include="object").columns:
        out[col] = out[col].str.strip()
    out["TotalCharges"] = pd.to_numeric(out["TotalCharges"].replace("", np.nan), errors="coerce")
    out["SeniorCitizen"] = out["SeniorCitizen"].astype(int)
    out = out.drop_duplicates(subset=[config.ID_COLUMN])
    return out


def numeric_columns(df: pd.DataFrame) -> list[str]:
    return df.select_dtypes(include="number").columns.tolist()


def categorical_columns(df: pd.DataFrame, exclude: tuple[str, ...] = (config.ID_COLUMN,)) -> list[str]:
    return [c for c in df.select_dtypes(exclude="number").columns if c not in exclude]


def summary_statistics(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    num = df[numeric_columns(df)].describe().T
    num["median"] = df[numeric_columns(df)].median()
    num["skew"] = df[numeric_columns(df)].skew()
    num["kurtosis"] = df[numeric_columns(df)].kurtosis()
    cat = df[categorical_columns(df)].describe().T
    return {"numeric": num.round(4), "categorical": cat}


def missing_values_report(df: pd.DataFrame) -> pd.DataFrame:
    report = pd.DataFrame({
        "missing_count": df.isna().sum(),
        "missing_pct": (df.isna().mean() * 100).round(3),
        "dtype": df.dtypes.astype(str),
    })
    return report.sort_values("missing_count", ascending=False)


def data_types_report(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "dtype": df.dtypes.astype(str),
        "n_unique": df.nunique(),
        "sample_value": df.iloc[0] if len(df) else None,
    })


def impute_numeric(df: pd.DataFrame, strategy: str = "median",
                   columns: list[str] | None = None) -> tuple[pd.DataFrame, dict[str, dict]]:
    """Impute missing values in numeric columns. Returns (imputed_df, details)."""
    if strategy not in {"mean", "median", "zero"}:
        raise ValueError(f"Unsupported strategy: {strategy}")
    out = df.copy()
    details: dict[str, dict] = {}
    for col in columns or numeric_columns(out):
        n_missing = int(out[col].isna().sum())
        if n_missing == 0:
            continue
        fill = 0.0 if strategy == "zero" else float(getattr(out[col], strategy)())
        out[col] = out[col].fillna(fill)
        details[col] = {"strategy": strategy, "fill_value": round(fill, 4), "imputed": n_missing}
    return out, details


def normalize(df: pd.DataFrame, columns: list[str] | None = None,
              method: str = "minmax") -> tuple[pd.DataFrame, pd.DataFrame]:
    """Scale numeric columns with min-max ([0, 1]) or z-score standardization.
    Returns (normalized_df, before/after comparison table)."""
    columns = columns or config.NUMERIC_COLUMNS
    scaler = {"minmax": MinMaxScaler(), "zscore": StandardScaler()}.get(method)
    if scaler is None:
        raise ValueError(f"Unsupported method: {method}")
    out = df.copy()
    out[columns] = scaler.fit_transform(out[columns])
    comparison = pd.DataFrame({
        "before_min": df[columns].min(), "before_max": df[columns].max(),
        "before_mean": df[columns].mean(), "after_min": out[columns].min(),
        "after_max": out[columns].max(), "after_mean": out[columns].mean(),
        "after_std": out[columns].std(),
    }).round(4)
    return out, comparison
