"""
scan_breakdown.py — Phase 2, Step 6.7: where did one workflow run's Athena scan go?

dbt prefixes every SQL it sends with a comment like
    /* {"app": "dbt", "node_id": "model.gharchive.stg_events", ...} */
Athena stores each query's full text and bytes scanned. This script takes one workflow
run, finds all Athena queries in the 'gharchive' workgroup during that run, pulls the
node_id out of each query, and adds up bytes scanned per model / test / seed.

Read-only: costs nothing, changes nothing. Uses the permissions in gharchive-backfill.

Usage:
    AWS_PROFILE=gharchive python orchestration/scan_breakdown.py PkMIFckyOct90jA

Output: the top nodes by bytes scanned, totals per type, and
orchestration/scan_breakdown_<run_id>.csv with every node.
"""

import argparse
import csv
import re
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

import boto3

REGION = "us-east-1"
WORKFLOW_ARN = "arn:aws:airflow-serverless:us-east-1:894566155139:workflow/gharchive-daily-JKPasmtXeE"
WORKGROUP = "gharchive"
TOP_N = 20
NODE_ID = re.compile(r'"node_id":\s*"([^"]+)"')


def run_window(mwaa, run_id: str):
    """Start and end time of one workflow run."""
    detail = mwaa.get_workflow_run(WorkflowArn=WORKFLOW_ARN, RunId=run_id)["RunDetail"]
    start = detail["StartedOn"]
    if detail.get("Duration"):
        end = start + timedelta(seconds=detail["Duration"])
    else:
        end = detail["ModifiedAt"]
    return start, end, detail["RunState"]


def queries_in_window(athena, start, end) -> list[dict]:
    """All query executions submitted in the workgroup between start and end (newest-first paging)."""
    found, token = [], None
    while True:
        kwargs = {"WorkGroup": WORKGROUP, "MaxResults": 50}
        if token:
            kwargs["NextToken"] = token
        page = athena.list_query_executions(**kwargs)
        ids = page.get("QueryExecutionIds", [])
        if not ids:
            break
        reached_older = False
        for q in athena.batch_get_query_execution(QueryExecutionIds=ids)["QueryExecutions"]:
            submitted = q["Status"]["SubmissionDateTime"]
            if start <= submitted <= end:
                found.append(q)
            elif submitted < start:
                reached_older = True
        token = page.get("NextToken")
        if reached_older or not token:
            break
    return found


def short_name(node_id: str) -> tuple[str, str]:
    """'model.gharchive.stg_events' -> ('model', 'stg_events');
    'test.gharchive.not_null_stg_events_event_id.a1b2c3' -> ('test', 'not_null_stg_events_event_id')."""
    if node_id == "other":
        return "other", "(no dbt node_id: dbt's own metadata queries)"
    parts = node_id.split(".")
    node_type, name = parts[0], parts[2] if len(parts) > 2 else node_id
    return node_type, name


def main() -> None:
    parser = argparse.ArgumentParser(description="Athena bytes scanned per dbt node for one workflow run.")
    parser.add_argument("run_id", help="Workflow RunId, e.g. from orchestration/backfill_results.csv")
    args = parser.parse_args()

    session = boto3.Session(region_name=REGION)
    start, end, state = run_window(session.client("mwaa-serverless"), args.run_id)
    queries = queries_in_window(session.client("athena"), start, end)

    per_node = defaultdict(lambda: {"queries": 0, "bytes": 0})
    for q in queries:
        match = NODE_ID.search(q.get("Query", ""))
        node_id = match.group(1) if match else "other"
        per_node[node_id]["queries"] += 1
        per_node[node_id]["bytes"] += q.get("Statistics", {}).get("DataScannedInBytes", 0)

    total = sum(v["bytes"] for v in per_node.values())
    rows = []
    for node_id, v in per_node.items():
        node_type, name = short_name(node_id)
        rows.append({"type": node_type, "name": name, "queries": v["queries"], "bytes": v["bytes"],
                     "gb": round(v["bytes"] / 1e9, 2),
                     "pct": round(100 * v["bytes"] / total, 1) if total else 0.0})
    rows.sort(key=lambda r: r["bytes"], reverse=True)

    print(f"Run {args.run_id} ({state}), {start:%Y-%m-%d %H:%M} to {end:%H:%M} UTC")
    print(f"{len(queries)} Athena queries, {total / 1e9:.1f} GB scanned in total\n")
    print(f"{'#':>3}  {'type':<6} {'name':<62} {'queries':>7} {'GB':>8} {'%':>6}")
    for i, r in enumerate(rows[:TOP_N], start=1):
        print(f"{i:>3}  {r['type']:<6} {r['name'][:62]:<62} {r['queries']:>7} {r['gb']:>8.2f} {r['pct']:>5.1f}%")

    print("\nBy type:")
    by_type = defaultdict(lambda: {"nodes": 0, "bytes": 0})
    for r in rows:
        by_type[r["type"]]["nodes"] += 1
        by_type[r["type"]]["bytes"] += r["bytes"]
    for t, v in sorted(by_type.items(), key=lambda kv: kv[1]["bytes"], reverse=True):
        pct = 100 * v["bytes"] / total if total else 0
        print(f"  {t:<6} {v['nodes']:>3} nodes  {v['bytes'] / 1e9:>8.2f} GB  {pct:>5.1f}%")

    out = Path(__file__).with_name(f"scan_breakdown_{args.run_id}.csv")
    with out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["type", "name", "queries", "bytes", "gb", "pct"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nAll {len(rows)} nodes saved to {out}")


if __name__ == "__main__":
    main()