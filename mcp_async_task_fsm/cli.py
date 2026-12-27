"""CLI entrypoint for mcp-async-task-fsm."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import TaskError, TaskRegistry


def _run_scenario(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    reg = TaskRegistry(default_ttl_ms=10_000, base_poll_ms=250, max_poll_ms=8000)
    results: List[Dict[str, Any]] = []
    for ev in events:
        op = ev.get("op")
        if op == "create":
            rec = reg.create_task(ev["taskId"], now_ms=int(ev["nowMs"]), ttl_ms=ev.get("ttlMs"))
            results.append({"op": op, "taskId": rec.task_id, "status": rec.status})
        elif op == "transition":
            rec = reg.transition(
                ev["taskId"],
                ev["toStatus"],
                now_ms=int(ev["nowMs"]),
                status_message=ev.get("message"),
                result=ev.get("result"),
            )
            results.append({"op": op, "taskId": rec.task_id, "status": rec.status})
        elif op == "poll":
            rec = reg.get_task(ev["taskId"], now_ms=int(ev["nowMs"]), count_poll=True)
            results.append({"op": op, "taskId": rec.task_id, "status": rec.status, "nextPollMs": rec.poll_interval_ms})
        else:
            raise TaskError(f"Unsupported event op '{op}'.")
    page = reg.list_tasks(limit=20)
    return {"events": results, "page": page.to_dict()}


def _demo_events() -> List[Dict[str, Any]]:
    return [
        {"op": "create", "taskId": "job-01", "nowMs": 1000, "ttlMs": 15000},
        {"op": "poll", "taskId": "job-01", "nowMs": 1500},
        {"op": "transition", "taskId": "job-01", "toStatus": "input_required", "nowMs": 2000, "message": "Confirm schema"},
        {"op": "transition", "taskId": "job-01", "toStatus": "working", "nowMs": 3000, "message": "Resumed"},
        {"op": "transition", "taskId": "job-01", "toStatus": "completed", "nowMs": 5000, "result": {"ok": True}},
        {"op": "create", "taskId": "job-02", "nowMs": 1200, "ttlMs": 2000},
        {"op": "poll", "taskId": "job-02", "nowMs": 4000},
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mcp-async-task-fsm",
        description="Simulate and validate MCP async task state machines, TTL expiry, backoff, and pagination.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in task lifecycle demo")
    parser.add_argument("--input", type=str, help="Path to JSON file containing a list of task lifecycle operations")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.demo:
        summary = _run_scenario(_demo_events())
        print(json.dumps({"demo": True, **summary}, indent=2))
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        payload = json.loads(Path(args.input).read_text(encoding="utf-8"))
        if not isinstance(payload, list):
            raise TaskError("Input JSON must be a list of operation objects.")
        summary = _run_scenario(payload)
    except (OSError, json.JSONDecodeError, TaskError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        for item in summary["page"]["tasks"]:
            print(f"{item['taskId']}: status={item['status']} polls={item['pollCount']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
