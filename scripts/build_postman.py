"""Generate the Postman collection (postman/prefect_api.postman_collection.json)."""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "postman"


def test_script(status: int, extra: list[str] | None = None) -> list[dict]:
    lines = [f'pm.test("Status code is {status}", function () {{ pm.response.to.have.status({status}); }});',
             'pm.test("Response time < 3000 ms", function () { pm.expect(pm.response.responseTime).to.be.below(3000); });']
    if status < 300:
        lines.append('pm.test("Response is JSON", function () { pm.response.to.be.json; });')
    return [{"listen": "test", "script": {"type": "text/javascript", "exec": lines + (extra or [])}}]


def req(name, method, path, body=None, status=200, extra=None, auth_header="Bearer {{PREFECT_API_KEY}}"):
    r = {
        "name": name,
        "event": test_script(status, extra),
        "request": {
            "method": method,
            "header": [{"key": "Content-Type", "value": "application/json"},
                       {"key": "Authorization", "value": auth_header}],
            "url": {"raw": "{{PREFECT_API_URL}}" + path, "host": ["{{PREFECT_API_URL}}"],
                    "path": [p for p in path.split("/") if p]},
        },
    }
    if body is not None:
        r["request"]["body"] = {"mode": "raw", "raw": json.dumps(body, indent=2),
                                "options": {"raw": {"language": "json"}}}
    return r


items = [
    req("01 List flows", "POST", "/flows/filter", {"limit": 10, "sort": "CREATED_DESC"},
        extra=['pm.test("At least one flow", () => pm.expect(pm.response.json().length).to.be.above(0));']),
    req("02 Read flow by name", "GET", "/flows/name/{{FLOW_NAME}}",
        extra=['pm.collectionVariables.set("FLOW_ID", pm.response.json().id);',
               'pm.test("Flow name matches", () => pm.expect(pm.response.json().name).to.eql(pm.variables.get("FLOW_NAME")));']),
    req("03 Read flow by id", "GET", "/flows/{{FLOW_ID}}"),
    req("04 List deployments", "POST", "/deployments/filter", {"limit": 10}),
    req("05 Read deployment by name", "GET", "/deployments/name/{{FLOW_NAME}}/{{DEPLOYMENT_NAME}}",
        extra=['pm.collectionVariables.set("DEPLOYMENT_ID", pm.response.json().id);',
               'pm.test("Deployment has a schedule", () => pm.expect(pm.response.json().schedules.length).to.be.above(0));']),
    req("06 Read deployment schedules", "GET", "/deployments/{{DEPLOYMENT_ID}}/schedules",
        extra=['pm.test("Runs every 120 s", () => pm.expect(pm.response.json()[0].schedule.interval).to.eql(120));']),
    req("07 List recent flow runs", "POST", "/flow_runs/filter",
        {"limit": 5, "sort": "EXPECTED_START_TIME_DESC",
         "flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}}},
        extra=['const runs = pm.response.json(); if (runs.length) { pm.collectionVariables.set("FLOW_RUN_ID", runs[0].id); }']),
    req("08 Read flow run", "GET", "/flow_runs/{{FLOW_RUN_ID}}"),
    req("09 Count flow runs by state", "POST", "/flow_runs/count",
        {"flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}}}),
    req("10 List task runs of flow run", "POST", "/task_runs/filter",
        {"limit": 50, "flow_runs": {"id": {"any_": ["{{FLOW_RUN_ID}}"]}}}),
    req("11 Read flow run logs", "POST", "/logs/filter",
        {"limit": 20, "sort": "TIMESTAMP_DESC", "logs": {"flow_run_id": {"any_": ["{{FLOW_RUN_ID}}"]}}}),
    req("12 List work pools", "POST", "/work_pools/filter", {"limit": 10}),
    req("13 List artifacts", "POST", "/artifacts/filter", {"limit": 10, "sort": "CREATED_DESC"}),
    req("14 Trigger flow run from deployment", "POST", "/deployments/{{DEPLOYMENT_ID}}/create_flow_run",
        {"tags": ["triggered-via-postman"]}, status=201,
        extra=['pm.test("New run is SCHEDULED", () => pm.expect(pm.response.json().state.type).to.eql("SCHEDULED"));']),
    req("15 Negative - flow not found", "GET", "/flows/00000000-0000-0000-0000-000000000000", status=404),
    req("16 Negative - invalid body", "POST", "/flow_runs/filter", {"limit": "abc"}, status=422),
    req("17 Negative - invalid API key (Prefect Cloud only)", "GET", "/flows/name/{{FLOW_NAME}}", status=401,
        auth_header="Bearer invalid-key"),
]

collection = {
    "info": {"name": "Prefect API - Telco Churn Pipeline",
             "description": "Retrieve application details (flows, deployments, runs, logs, work pools, artifacts) "
                            "from the Prefect Cloud REST API and verify HTTP status codes.",
             "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json"},
    "item": items,
    "variable": [{"key": "FLOW_NAME", "value": "telco-churn-data-pipeline"},
                 {"key": "DEPLOYMENT_NAME", "value": "churn-pipeline-every-2-min"},
                 {"key": "FLOW_ID", "value": ""}, {"key": "DEPLOYMENT_ID", "value": ""},
                 {"key": "FLOW_RUN_ID", "value": ""}],
}
environment = {
    "name": "Prefect Cloud",
    "values": [
        {"key": "PREFECT_API_URL",
         "value": "https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>",
         "enabled": True},
        {"key": "PREFECT_API_KEY", "value": "<YOUR_PREFECT_API_KEY>", "type": "secret", "enabled": True},
    ],
}

OUT.mkdir(exist_ok=True)
(OUT / "prefect_api.postman_collection.json").write_text(json.dumps(collection, indent=2))
(OUT / "prefect_cloud.postman_environment.json").write_text(json.dumps(environment, indent=2))
print("written", OUT)
