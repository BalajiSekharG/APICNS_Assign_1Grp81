"""API testing (activity 3.3): call Prefect REST endpoints, verify HTTP status codes and
record sample request/response pairs as documentation (outputs/api/api_test_report.md).

Usage:  python -m api_access.api_tests
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import requests

from churn_pipeline import config

from .prefect_api import PrefectAPI

OUT_DIR = config.OUTPUT_DIR / "api"


def run_tests(api: PrefectAPI) -> list[dict]:
    flow, dep = config.FLOW_NAME, config.DEPLOYMENT_NAME
    ctx: dict = {}

    def deployment_id() -> str:
        if "dep_id" not in ctx:
            ctx["dep_id"] = api.get_deployment_by_name(flow, dep)["id"]
        return ctx["dep_id"]

    cases = [
        ("List flows", "POST", lambda: "/flows/filter", {"limit": 5}, 200),
        ("Read flow by name", "GET", lambda: f"/flows/name/{flow}", None, 200),
        ("List deployments", "POST", lambda: "/deployments/filter", {"limit": 5}, 200),
        ("Read deployment by name", "GET", lambda: f"/deployments/name/{flow}/{dep}", None, 200),
        ("Read deployment schedules", "GET", lambda: f"/deployments/{deployment_id()}/schedules", None, 200),
        ("List recent flow runs", "POST", lambda: "/flow_runs/filter",
         {"limit": 3, "sort": "EXPECTED_START_TIME_DESC"}, 200),
        ("Count completed flow runs", "POST", lambda: "/flow_runs/count",
         {"flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}}}, 200),
        ("List work pools", "POST", lambda: "/work_pools/filter", {"limit": 5}, 200),
        ("List artifacts", "POST", lambda: "/artifacts/filter", {"limit": 3}, 200),
        ("List logs", "POST", lambda: "/logs/filter", {"limit": 3, "sort": "TIMESTAMP_DESC"}, 200),
        ("Trigger flow run from deployment", "POST", lambda: f"/deployments/{deployment_id()}/create_flow_run",
         {"tags": ["api-test"]}, 201),
        ("Read non-existent flow (negative)", "GET", lambda: f"/flows/{uuid.uuid4()}", None, 404),
        ("Invalid request body (negative)", "POST", lambda: "/flow_runs/filter", {"limit": "abc"}, 422),
    ]
    results = []
    for name, method, path_fn, body, expected in cases:
        try:
            path = path_fn()
            resp = api.request(method, path, body, expected=(expected,))
            status, ok, note = resp.status_code, True, ""
        except requests.HTTPError as e:
            status, ok, note = (e.response.status_code if e.response is not None else None), False, str(e)[:200]
        except Exception as e:  # noqa: BLE001
            status, ok, note = None, False, str(e)[:200]
        call = api.history[-1] if api.history else None
        results.append({"name": name, "method": method, "path": call.path if call else "-",
                        "expected": expected, "actual": status, "passed": ok,
                        "elapsed_ms": call.elapsed_ms if call else None, "request": body,
                        "response": call.response_body if call else note, "note": note})

    if api.is_cloud:
        resp = api.request("GET", "/flows/name/" + flow, api_key="invalid-key", expected=(401, 403))
        results.append({"name": "Invalid API key (negative)", "method": "GET", "path": "/flows/name/" + flow,
                        "expected": "401/403", "actual": resp.status_code, "passed": True,
                        "elapsed_ms": api.history[-1].elapsed_ms, "request": None,
                        "response": api.history[-1].response_body, "note": ""})
    return results


def _truncate(obj, limit: int = 1500) -> str:
    if isinstance(obj, list) and len(obj) > 2:
        obj = obj[:2] + [f"... {len(obj) - 2} more items"]
    text = json.dumps(obj, indent=2, default=str)
    return text if len(text) <= limit else text[:limit] + "\n... (truncated)"


def write_report(api: PrefectAPI, results: list[dict]) -> str:
    passed = sum(r["passed"] for r in results)
    lines = ["# Prefect API test report", "",
             f"- API base URL: `{api.base_url}`",
             f"- Executed: {datetime.now(timezone.utc).isoformat(timespec='seconds')} UTC",
             f"- Result: **{passed}/{len(results)} passed**", "",
             "| # | Test | Method | Endpoint | Expected | Actual | Result | Time (ms) |",
             "|---|---|---|---|---|---|---|---|"]
    for i, r in enumerate(results, 1):
        lines.append(f"| {i} | {r['name']} | {r['method']} | `{r['path']}` | {r['expected']} | {r['actual']} | "
                     f"{'PASS' if r['passed'] else 'FAIL'} | {r['elapsed_ms']} |")
    lines += ["", "## Sample requests and responses", ""]
    for i, r in enumerate(results, 1):
        lines += [f"### {i}. {r['name']}", "", f"`{r['method']} {{PREFECT_API_URL}}{r['path']}` -> **{r['actual']}**", ""]
        if r["request"] is not None:
            lines += ["Request body:", "```json", _truncate(r["request"]), "```"]
        lines += ["Response body:", "```json", _truncate(r["response"]), "```", ""]
    return "\n".join(lines)


def main() -> None:
    api = PrefectAPI.from_settings()
    results = run_tests(api)
    for r in results:
        print(f"[{'PASS' if r['passed'] else 'FAIL'}] {r['method']:4} {r['path']:<70} "
              f"expected={r['expected']} actual={r['actual']} ({r['elapsed_ms']} ms)")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "api_test_report.md").write_text(write_report(api, results))
    (OUT_DIR / "api_test_results.json").write_text(json.dumps(results, indent=2, default=str))
    passed = sum(r["passed"] for r in results)
    print(f"\n{passed}/{len(results)} API tests passed. Report: {OUT_DIR / 'api_test_report.md'}")
    raise SystemExit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    main()
