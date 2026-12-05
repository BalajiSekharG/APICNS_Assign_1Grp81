"""Retrieve and display key application details via Prefect's built-in REST APIs
(activities 3.1 and 3.2).

Details shown: flows, deployments (with schedule), recent flow runs, run statistics,
task runs of the latest run, work pools, artifacts and latest logs.
Results are printed as tables and saved to outputs/api/ as JSON and HTML.

Usage:
    python -m api_access.app_details               # display details
    python -m api_access.app_details --trigger     # also trigger a run via the API
"""
from __future__ import annotations

import argparse
import html
import json
from datetime import datetime, timezone

from tabulate import tabulate

from churn_pipeline import config

from .prefect_api import PrefectAPI

OUT_DIR = config.OUTPUT_DIR / "api"
FINISHED_OR_ACTIVE = ["COMPLETED", "FAILED", "CRASHED", "CANCELLED", "RUNNING", "PENDING"]


def _ts(value: str | None) -> str:
    return value.replace("T", " ")[:19] if value else "-"


def _schedule_text(schedules: list[dict]) -> str:
    parts = []
    for s in schedules:
        sch = s.get("schedule") or {}
        if "interval" in sch:
            parts.append(f"every {int(sch['interval'])}s")
        elif "cron" in sch:
            parts.append(f"cron '{sch['cron']}'")
        elif "rrule" in sch:
            parts.append(f"rrule {sch['rrule']}")
        parts[-1:] = [parts[-1] + (" (active)" if s.get("active") else " (paused)")] if parts else []
    return ", ".join(parts) or "none"


def collect_details(api: PrefectAPI, flow_name: str, deployment_name: str, trigger: bool = False) -> dict:
    flows = api.list_flows()
    flow_names = {f["id"]: f["name"] for f in flows}
    deployments = api.list_deployments()

    target = next((d for d in deployments if d["name"] == deployment_name
                   and flow_names.get(d["flow_id"]) == flow_name), None)
    if target:
        target = api.get_deployment_by_name(flow_name, deployment_name)
        target["schedules"] = api.get_deployment_schedules(target["id"])

    triggered = api.create_flow_run(target["id"]) if trigger and target else None
    runs = api.list_flow_runs(limit=10, state_types=FINISHED_OR_ACTIVE, sort="START_TIME_DESC")
    upcoming = api.list_flow_runs(limit=5, state_types=["SCHEDULED"], sort="EXPECTED_START_TIME_ASC")
    stats = {
        "total_flow_runs": api.count_flow_runs(),
        "completed": api.count_flow_runs(["COMPLETED"]),
        "failed": api.count_flow_runs(["FAILED", "CRASHED"]),
        "scheduled": api.count_flow_runs(["SCHEDULED"]),
        "running": api.count_flow_runs(["RUNNING", "PENDING"]),
    }
    completed = [r for r in runs if r.get("state_type") == "COMPLETED"]
    latest_done = next((r for r in completed if r.get("deployment_id")), completed[0] if completed else None)
    task_runs = []
    if latest_done:
        run_ids = [latest_done["id"]] + [s["id"] for s in api.list_subflow_runs(latest_done["id"])]
        task_runs = api.list_task_runs(run_ids)
    logs = api.list_logs(latest_done["id"], limit=15) if latest_done else []

    return {
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "api_url": api.base_url,
        "flows": [{"name": f["name"], "id": f["id"], "created": _ts(f.get("created")),
                   "tags": ", ".join(f.get("tags") or [])} for f in flows],
        "deployments": [{
            "name": d["name"], "flow": flow_names.get(d["flow_id"], d["flow_id"]), "id": d["id"],
            "status": d.get("status", "-"), "paused": d.get("paused"),
            "schedule": _schedule_text(d.get("schedules") or []),
            "work_pool": d.get("work_pool_name") or "(served process)",
            "tags": ", ".join(d.get("tags") or []), "updated": _ts(d.get("updated")),
        } for d in deployments],
        "target_deployment": target and {
            "name": target["name"], "id": target["id"], "status": target.get("status"),
            "schedule": _schedule_text(target["schedules"]), "parameters": target.get("parameters"),
            "entrypoint": target.get("entrypoint"), "description": target.get("description"),
        },
        "triggered_flow_run": triggered and {"id": triggered["id"], "name": triggered["name"],
                                             "state": triggered.get("state_type")},
        "flow_run_stats": stats,
        "recent_flow_runs": [{
            "name": r["name"], "flow": flow_names.get(r["flow_id"], r["flow_id"]),
            "state": r.get("state_name"), "start": _ts(r.get("start_time") or r.get("expected_start_time")),
            "duration_s": round(r.get("total_run_time") or 0, 2),
            "deployment_id": (r.get("deployment_id") or "-")[:8],
        } for r in runs],
        "upcoming_scheduled_runs": [{
            "name": r["name"], "expected_start": _ts(r.get("expected_start_time")),
            "state": r.get("state_name"),
        } for r in upcoming],
        "latest_completed_run": latest_done and latest_done["name"],
        "latest_completed_run_tasks": [{
            "task": t["name"], "state": t.get("state_name"),
            "duration_s": round(t.get("total_run_time") or 0, 3),
        } for t in task_runs],
        "work_pools": [{"name": w["name"], "type": w["type"], "status": w.get("status"),
                        "paused": w.get("is_paused")} for w in api.list_work_pools()],
        "artifacts": [{"key": a.get("key") or "-", "type": a.get("type"), "created": _ts(a.get("created")),
                       "description": (a.get("description") or "")[:60]} for a in api.list_artifacts()],
        "latest_logs": [{"time": _ts(lg.get("timestamp")), "level": lg.get("level"),
                         "message": lg.get("message", "").splitlines()[0][:110]} for lg in logs],
        "api_calls": [{"method": c.method, "path": c.path, "status": c.status_code,
                       "elapsed_ms": c.elapsed_ms} for c in api.history],
    }


SECTIONS = [
    ("1. Flows", "flows"), ("2. Deployments", "deployments"), ("3. Recent flow runs", "recent_flow_runs"),
    ("3b. Upcoming scheduled runs", "upcoming_scheduled_runs"),
    ("4. Task runs of latest completed run", "latest_completed_run_tasks"), ("5. Work pools", "work_pools"),
    ("6. Artifacts", "artifacts"), ("7. Latest logs", "latest_logs"), ("API calls made", "api_calls"),
]


def print_details(d: dict) -> None:
    print(f"\nPrefect application details  |  API: {d['api_url']}  |  retrieved {d['retrieved_at_utc']}")
    if d["target_deployment"]:
        print("\n== Pipeline deployment ==")
        print(tabulate(d["target_deployment"].items(), tablefmt="github"))
    if d["triggered_flow_run"]:
        print("\n== Flow run triggered via API ==")
        print(tabulate(d["triggered_flow_run"].items(), tablefmt="github"))
    print("\n== Flow run statistics ==")
    print(tabulate(d["flow_run_stats"].items(), tablefmt="github"))
    for title, key in SECTIONS:
        print(f"\n== {title} ({len(d[key])}) ==")
        print(tabulate(d[key], headers="keys", tablefmt="github") if d[key] else "(none)")


def render_html(d: dict) -> str:
    def table(rows) -> str:
        if not rows:
            return "<p><em>none</em></p>"
        if isinstance(rows, dict):
            rows = [{"field": k, "value": json.dumps(v) if isinstance(v, (dict, list)) else v}
                    for k, v in rows.items()]
        head = "".join(f"<th>{html.escape(str(k))}</th>" for k in rows[0])
        body = "".join("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in r.values()) + "</tr>"
                       for r in rows)
        return f"<table><tr>{head}</tr>{body}</table>"

    blocks = [("Pipeline deployment", d["target_deployment"] or []),
              ("Flow run triggered via API", d["triggered_flow_run"] or []),
              ("Flow run statistics", d["flow_run_stats"])]
    blocks += [(t, d[k]) for t, k in SECTIONS]
    sections = "".join(f"<h2>{html.escape(t)}</h2>{table(rows)}" for t, rows in blocks)
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>Prefect application details</title>
<style>body{{font-family:Segoe UI,Arial,sans-serif;margin:24px;color:#1f2937}}
h1{{color:#1d4ed8}}h2{{margin-top:28px;border-bottom:2px solid #e5e7eb}}
table{{border-collapse:collapse;width:100%;font-size:13px}}th{{background:#1d4ed8;color:#fff;text-align:left}}
td,th{{border:1px solid #e5e7eb;padding:6px 8px}}tr:nth-child(even){{background:#f3f4f6}}</style></head>
<body><h1>Telco Churn Pipeline - Application Details via Prefect API</h1>
<p>API: <code>{html.escape(d['api_url'])}</code> | Retrieved: {d['retrieved_at_utc']} UTC</p>{sections}</body></html>"""


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--flow", default=config.FLOW_NAME)
    p.add_argument("--deployment", default=config.DEPLOYMENT_NAME)
    p.add_argument("--trigger", action="store_true", help="Create a flow run of the deployment via the API")
    a = p.parse_args()

    api = PrefectAPI.from_settings()
    details = collect_details(api, a.flow, a.deployment, a.trigger)
    print_details(details)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "app_details.json").write_text(json.dumps(details, indent=2, default=str))
    (OUT_DIR / "app_details.html").write_text(render_html(details))
    print(f"\nSaved {OUT_DIR / 'app_details.json'} and {OUT_DIR / 'app_details.html'}")


if __name__ == "__main__":
    main()
