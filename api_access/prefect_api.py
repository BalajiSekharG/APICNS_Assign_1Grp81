"""Thin client over the Prefect REST API (works with Prefect Cloud and self-hosted servers).

Connection settings come from PREFECT_API_URL / PREFECT_API_KEY (environment variables or
the active Prefect profile created by `prefect cloud login`).
Prefect Cloud API URL format:
  https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field

import requests


def resolve_settings() -> tuple[str, str | None]:
    url = os.getenv("PREFECT_API_URL")
    key = os.getenv("PREFECT_API_KEY")
    if not url:
        try:
            from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL

            url = PREFECT_API_URL.value()
            key = key or (PREFECT_API_KEY.value().get_secret_value() if PREFECT_API_KEY.value() else None)
        except Exception:  # noqa: BLE001
            url = None
    if not url:
        raise RuntimeError("PREFECT_API_URL is not set. Run `prefect cloud login` or export PREFECT_API_URL.")
    return url.rstrip("/"), key


@dataclass
class ApiCall:
    method: str
    path: str
    status_code: int
    elapsed_ms: float
    request_body: dict | None
    response_body: object


@dataclass
class PrefectAPI:
    base_url: str
    api_key: str | None = None
    timeout: int = 30
    history: list[ApiCall] = field(default_factory=list)

    @classmethod
    def from_settings(cls) -> "PrefectAPI":
        return cls(*resolve_settings())

    @property
    def is_cloud(self) -> bool:
        return "api.prefect.cloud" in self.base_url

    def headers(self, api_key: str | None = None) -> dict:
        h = {"Content-Type": "application/json", "Accept": "application/json"}
        key = api_key if api_key is not None else self.api_key
        if key:
            h["Authorization"] = f"Bearer {key}"
        return h

    def request(self, method: str, path: str, body: dict | None = None,
                expected: tuple[int, ...] = (200,), api_key: str | None = None) -> requests.Response:
        start = time.perf_counter()
        resp = requests.request(method, f"{self.base_url}{path}", json=body,
                                headers=self.headers(api_key), timeout=self.timeout)
        elapsed = round((time.perf_counter() - start) * 1000, 1)
        try:
            payload = resp.json()
        except ValueError:
            payload = resp.text
        self.history.append(ApiCall(method, path, resp.status_code, elapsed, body, payload))
        if resp.status_code not in expected:
            raise requests.HTTPError(
                f"{method} {path} returned {resp.status_code} (expected {expected}): {str(payload)[:300]}",
                response=resp)
        return resp

    # ----- Flows -----
    def list_flows(self, limit: int = 20) -> list[dict]:
        return self.request("POST", "/flows/filter", {"limit": limit, "sort": "CREATED_DESC"}).json()

    def get_flow(self, flow_id: str) -> dict:
        return self.request("GET", f"/flows/{flow_id}").json()

    def get_flow_by_name(self, name: str) -> dict:
        return self.request("GET", f"/flows/name/{name}").json()

    # ----- Deployments -----
    def list_deployments(self, limit: int = 20) -> list[dict]:
        return self.request("POST", "/deployments/filter", {"limit": limit, "sort": "CREATED_DESC"}).json()

    def get_deployment(self, deployment_id: str) -> dict:
        return self.request("GET", f"/deployments/{deployment_id}").json()

    def get_deployment_by_name(self, flow_name: str, deployment_name: str) -> dict:
        return self.request("GET", f"/deployments/name/{flow_name}/{deployment_name}").json()

    def get_deployment_schedules(self, deployment_id: str) -> list[dict]:
        return self.request("GET", f"/deployments/{deployment_id}/schedules").json()

    def create_flow_run(self, deployment_id: str, parameters: dict | None = None) -> dict:
        body = {"parameters": parameters or {}, "tags": ["triggered-via-api"]}
        return self.request("POST", f"/deployments/{deployment_id}/create_flow_run", body,
                            expected=(200, 201)).json()

    # ----- Flow runs / task runs / logs -----
    def list_flow_runs(self, limit: int = 10, deployment_id: str | None = None,
                       state_types: list[str] | None = None, sort: str = "EXPECTED_START_TIME_DESC") -> list[dict]:
        body: dict = {"limit": limit, "sort": sort}
        if state_types:
            body["flow_runs"] = {"state": {"type": {"any_": state_types}}}
        if deployment_id:
            body["deployments"] = {"id": {"any_": [deployment_id]}}
        return self.request("POST", "/flow_runs/filter", body).json()

    def get_flow_run(self, flow_run_id: str) -> dict:
        return self.request("GET", f"/flow_runs/{flow_run_id}").json()

    def count_flow_runs(self, state_types: list[str] | None = None) -> int:
        body = {"flow_runs": {"state": {"type": {"any_": state_types}}}} if state_types else {}
        return int(self.request("POST", "/flow_runs/count", body).json())

    def list_subflow_runs(self, parent_flow_run_id: str) -> list[dict]:
        body = {"flow_runs": {"parent_flow_run_id": {"any_": [parent_flow_run_id]}}}
        return self.request("POST", "/flow_runs/filter", body).json()

    def list_task_runs(self, flow_run_ids: list[str], limit: int = 50) -> list[dict]:
        body = {"limit": limit, "sort": "EXPECTED_START_TIME_ASC",
                "flow_runs": {"id": {"any_": flow_run_ids}}}
        return self.request("POST", "/task_runs/filter", body).json()

    def list_logs(self, flow_run_id: str | None = None, limit: int = 20) -> list[dict]:
        body: dict = {"limit": limit, "sort": "TIMESTAMP_DESC"}
        if flow_run_id:
            body["logs"] = {"flow_run_id": {"any_": [flow_run_id]}}
        return self.request("POST", "/logs/filter", body).json()

    # ----- Infrastructure / outputs -----
    def list_work_pools(self, limit: int = 20) -> list[dict]:
        return self.request("POST", "/work_pools/filter", {"limit": limit}).json()

    def list_artifacts(self, limit: int = 20) -> list[dict]:
        return self.request("POST", "/artifacts/filter", {"limit": limit, "sort": "CREATED_DESC"}).json()
