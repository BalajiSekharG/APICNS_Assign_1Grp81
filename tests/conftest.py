import numpy as np
import pandas as pd
import pytest


@pytest.fixture
def raw_df() -> pd.DataFrame:
    rng = np.random.default_rng(0)
    n = 400
    tenure = rng.integers(0, 73, n)
    monthly = rng.uniform(18, 120, n).round(2)
    total = (tenure * monthly).round(2).astype(str)
    total[:5] = " "
    yes_no = lambda: rng.choice(["Yes", "No"], n)  # noqa: E731
    return pd.DataFrame({
        "customerID": [f"C{i:04d}" for i in range(n)],
        "gender": rng.choice(["Male", "Female"], n), "SeniorCitizen": rng.integers(0, 2, n),
        "Partner": yes_no(), "Dependents": yes_no(), "tenure": tenure, "PhoneService": yes_no(),
        "MultipleLines": rng.choice(["Yes", "No", "No phone service"], n),
        "InternetService": rng.choice(["DSL", "Fiber optic", "No"], n),
        "OnlineSecurity": yes_no(), "OnlineBackup": yes_no(), "DeviceProtection": yes_no(),
        "TechSupport": yes_no(), "StreamingTV": yes_no(), "StreamingMovies": yes_no(),
        "Contract": rng.choice(["Month-to-month", "One year", "Two year"], n),
        "PaperlessBilling": yes_no(),
        "PaymentMethod": rng.choice(["Electronic check", "Mailed check", "Bank transfer (automatic)"], n),
        "MonthlyCharges": monthly, "TotalCharges": total,
        "Churn": np.where(tenure < 12, "Yes", rng.choice(["Yes", "No"], n, p=[0.1, 0.9])),
    })
