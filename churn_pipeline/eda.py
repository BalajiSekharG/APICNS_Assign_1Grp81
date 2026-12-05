"""Exploratory data analysis (activity 1.4): correlations, binning, encoding,
feature importance and univariate/bivariate visualizations."""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402
from scipy import stats  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.feature_selection import mutual_info_classif  # noqa: E402
from sklearn.metrics import accuracy_score, roc_auc_score  # noqa: E402
from sklearn.model_selection import train_test_split  # noqa: E402

from . import config  # noqa: E402
from .preprocessing import categorical_columns  # noqa: E402

sns.set_theme(style="whitegrid")


def target_as_int(df: pd.DataFrame, target: str = config.TARGET) -> pd.Series:
    return (df[target] == "Yes").astype(int) if df[target].dtype == object else df[target].astype(int)


# ---------- Correlations ----------

def numeric_correlations(df: pd.DataFrame, columns: list[str] | None = None) -> dict[str, pd.DataFrame]:
    columns = columns or config.NUMERIC_COLUMNS + ["SeniorCitizen"]
    data = df[columns].assign(**{f"{config.TARGET}_flag": target_as_int(df)})
    return {"pearson": data.corr(method="pearson").round(4),
            "spearman": data.corr(method="spearman").round(4)}


def numeric_vs_target(df: pd.DataFrame, columns: list[str] | None = None) -> pd.DataFrame:
    """Point-biserial correlation and ANOVA F-test between numeric features and churn."""
    y = target_as_int(df)
    rows = []
    for col in columns or config.NUMERIC_COLUMNS:
        r, p = stats.pointbiserialr(y, df[col])
        f, fp = stats.f_oneway(df.loc[y == 1, col], df.loc[y == 0, col])
        rows.append({"feature": col, "point_biserial_r": r, "r_p_value": p,
                     "anova_F": f, "anova_p_value": fp})
    return pd.DataFrame(rows).set_index("feature").round(6)


def cramers_v(x: pd.Series, y: pd.Series) -> tuple[float, float, float]:
    table = pd.crosstab(x, y)
    chi2, p, _, _ = stats.chi2_contingency(table)
    n = table.to_numpy().sum()
    r, k = table.shape
    v = np.sqrt((chi2 / n) / max(min(r - 1, k - 1), 1))
    return float(chi2), float(p), float(v)


def categorical_vs_target(df: pd.DataFrame, target: str = config.TARGET) -> pd.DataFrame:
    """Chi-square test and Cramer's V between every categorical feature and churn."""
    rows = []
    for col in categorical_columns(df):
        if col == target:
            continue
        chi2, p, v = cramers_v(df[col], df[target])
        rows.append({"feature": col, "chi2": chi2, "p_value": p, "cramers_v": v})
    return pd.DataFrame(rows).set_index("feature").sort_values("cramers_v", ascending=False).round(6)


def categorical_association_matrix(df: pd.DataFrame) -> pd.DataFrame:
    cols = categorical_columns(df)
    mat = pd.DataFrame(np.eye(len(cols)), index=cols, columns=cols)
    for i, a in enumerate(cols):
        for b in cols[i + 1:]:
            mat.loc[a, b] = mat.loc[b, a] = cramers_v(df[a], df[b])[2]
    return mat.round(4)


# ---------- Binning ----------

def bin_features(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, pd.DataFrame]]:
    """Equal-width business bins for tenure and quantile bins for charges, with churn rate per bin."""
    out = df.copy()
    out["tenure_group"] = pd.cut(out["tenure"], bins=[-1, 12, 24, 48, 60, np.inf],
                                 labels=["0-12m", "13-24m", "25-48m", "49-60m", "61-72m"])
    out["monthly_charges_band"] = pd.qcut(out["MonthlyCharges"], q=4,
                                          labels=["Low", "Medium", "High", "Very High"])
    out["total_charges_band"] = pd.qcut(out["TotalCharges"], q=4,
                                        labels=["Q1", "Q2", "Q3", "Q4"])
    y = target_as_int(out)
    summaries = {}
    for col in ["tenure_group", "monthly_charges_band", "total_charges_band"]:
        summaries[col] = (out.assign(churn_flag=y).groupby(col, observed=True)
                          .agg(customers=("churn_flag", "size"), churn_rate=("churn_flag", "mean"))
                          .round(4))
    return out, summaries


# ---------- Encoding ----------

def encode_features(df: pd.DataFrame, target: str = config.TARGET) -> tuple[pd.DataFrame, dict]:
    """Label-encode binary columns (incl. target) and one-hot encode multi-class columns."""
    out = df.drop(columns=[config.ID_COLUMN], errors="ignore").copy()
    cat_cols = [c for c in out.columns if out[c].dtype == object or str(out[c].dtype) == "category"]
    binary, multi = [], []
    for col in cat_cols:
        values = sorted(out[col].astype(str).unique())
        if len(values) == 2:
            mapping = {"No": 0, "Yes": 1} if set(values) == {"No", "Yes"} else {v: i for i, v in enumerate(values)}
            out[col] = out[col].astype(str).map(mapping).astype(int)
            binary.append(col)
        else:
            multi.append(col)
    out = pd.get_dummies(out, columns=multi, drop_first=False, dtype=int)
    return out, {"label_encoded": binary, "one_hot_encoded": multi, "n_features_after": out.shape[1] - 1}


# ---------- Feature importance ----------

def feature_importance(encoded: pd.DataFrame, target: str = config.TARGET,
                       random_state: int = 42) -> tuple[pd.DataFrame, dict]:
    X = encoded.drop(columns=[target])
    y = encoded[target]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=random_state)
    model = RandomForestClassifier(n_estimators=200, max_depth=8, random_state=random_state, n_jobs=-1)
    model.fit(X_train, y_train)
    proba = model.predict_proba(X_test)[:, 1]
    metrics = {"model": "RandomForestClassifier", "test_accuracy": round(accuracy_score(y_test, proba > 0.5), 4),
               "test_roc_auc": round(roc_auc_score(y_test, proba), 4),
               "train_rows": len(X_train), "test_rows": len(X_test)}
    mi = mutual_info_classif(X, y, random_state=random_state)
    importance = pd.DataFrame({"rf_importance": model.feature_importances_, "mutual_info": mi},
                              index=X.columns).sort_values("rf_importance", ascending=False).round(5)
    return importance, metrics


# ---------- Visualizations ----------

def _save(fig, path: Path) -> Path:
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_univariate(df: pd.DataFrame, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, config.NUMERIC_COLUMNS):
        sns.histplot(df[col], kde=True, ax=ax, color="steelblue")
        ax.set_title(f"Distribution of {col}")
    paths.append(_save(fig, out_dir / "univariate_numeric_histograms.png"))

    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, config.NUMERIC_COLUMNS):
        sns.boxplot(x=df[col], ax=ax, color="lightcoral")
        ax.set_title(f"Box plot of {col}")
    paths.append(_save(fig, out_dir / "univariate_numeric_boxplots.png"))

    fig, ax = plt.subplots(figsize=(5, 4))
    counts = df[config.TARGET].value_counts()
    ax.pie(counts, labels=counts.index, autopct="%1.1f%%", colors=["#4c72b0", "#dd8452"])
    ax.set_title("Churn distribution (target)")
    paths.append(_save(fig, out_dir / "univariate_target_pie.png"))

    cats = ["Contract", "InternetService", "PaymentMethod", "gender", "PaperlessBilling", "TechSupport"]
    fig, axes = plt.subplots(2, 3, figsize=(16, 8))
    for ax, col in zip(axes.flat, cats):
        sns.countplot(y=df[col], ax=ax, order=df[col].value_counts().index, palette="viridis",
                      hue=df[col], legend=False)
        ax.set_title(f"Count of {col}")
    paths.append(_save(fig, out_dir / "univariate_categorical_counts.png"))
    return paths


def plot_bivariate(df: pd.DataFrame, binned: pd.DataFrame, corr: pd.DataFrame,
                   cat_assoc: pd.DataFrame, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    fig, ax = plt.subplots(figsize=(7, 5))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="coolwarm", vmin=-1, vmax=1, ax=ax)
    ax.set_title("Pearson correlation (numeric features + churn)")
    paths.append(_save(fig, out_dir / "bivariate_correlation_heatmap.png"))

    fig, ax = plt.subplots(figsize=(13, 10))
    sns.heatmap(cat_assoc, cmap="YlGnBu", ax=ax, vmin=0, vmax=1)
    ax.set_title("Cramer's V association between categorical features")
    paths.append(_save(fig, out_dir / "bivariate_categorical_cramers_v.png"))

    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, config.NUMERIC_COLUMNS):
        sns.boxplot(data=df, x=config.TARGET, y=col, ax=ax, hue=config.TARGET, legend=False)
        ax.set_title(f"{col} by Churn")
    paths.append(_save(fig, out_dir / "bivariate_numeric_vs_churn_boxplots.png"))

    fig, ax = plt.subplots(figsize=(8, 6))
    sns.scatterplot(data=df.sample(min(len(df), 3000), random_state=0), x="tenure", y="MonthlyCharges",
                    hue=config.TARGET, alpha=0.6, ax=ax)
    ax.set_title("Tenure vs Monthly Charges coloured by Churn")
    paths.append(_save(fig, out_dir / "bivariate_tenure_vs_monthly_scatter.png"))

    y = target_as_int(binned)
    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    for ax, col in zip(axes.flat, ["Contract", "InternetService", "tenure_group", "monthly_charges_band"]):
        rate = binned.assign(churn_flag=y).groupby(col, observed=True)["churn_flag"].mean().sort_values()
        rate.plot.barh(ax=ax, color="indianred")
        ax.set_title(f"Churn rate by {col}")
        ax.set_xlabel("Churn rate")
    paths.append(_save(fig, out_dir / "bivariate_churn_rate_by_category.png"))
    return paths


def plot_feature_importance(importance: pd.DataFrame, out_dir: Path, top_n: int = 15) -> Path:
    fig, ax = plt.subplots(figsize=(9, 6))
    importance["rf_importance"].head(top_n).iloc[::-1].plot.barh(ax=ax, color="seagreen")
    ax.set_title(f"Top {top_n} features by Random Forest importance")
    return _save(fig, out_dir / "feature_importance.png")
