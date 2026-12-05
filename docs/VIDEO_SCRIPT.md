# Demo video outline (~10 minutes)

1. **Intro (0:30)** – group, business problem, dataset.
2. **Code walkthrough (2:00)** – `ingestion.py`, `preprocessing.py`, `eda.py`, `flows.py` (tasks, sub-flows, logging, artifacts).
3. **Run once (1:00)** – `python run_pipeline.py`; show console logs and `outputs/plots`.
4. **Schedule (1:30)** – `python deploy.py`; in Prefect Cloud show the deployment schedule (every 2 min).
5. **Dashboard (2:00)** – wait for 2–3 runs; show runs timeline, flow-run graph, logs tab, artifacts (summary statistics, missing values, feature importance, markdown report).
6. **EDA results (1:00)** – walk through the charts and key insights.
7. **API access (1:30)** – `python -m api_access.app_details` (console + HTML); explain the four+ details.
8. **API testing (1:00)** – run the Postman collection: show a 200, the 201 trigger (new run appears in Prefect Cloud), 404, 422 and 401 responses and the runner summary.
9. **Wrap-up (0:30)** – contributions and conclusion.
