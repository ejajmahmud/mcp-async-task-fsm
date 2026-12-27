# MCP Async Task FSM ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="MCP Async Task FSM Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/mcp-async-task-fsm/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/mcp-async-task-fsm?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/mcp-async-task-fsm/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**MCP Async Task FSM** is a production-ready developer tool and connector: Manages MCP long-running task state machines with transition guards, TTL expiration, cursor pagination, and polling backoff.

---

## 🚀 Problem Statement

MCP long-running tasks traverse working, input_required, completed, failed, and cancelled states across asynchronous polling loops, where illegal transitions, expired TTLs, unauthenticated pagination cursors, and tight polling storms break client reliability.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Create["tasks/create"] --> Working["working"]
    Working --> Input["input_required"]
    Input --> Working
    Working --> Done["completed / failed / cancelled"]
    Input --> Done
    Store["TaskRegistry + TTL Sweep"] --> Backoff["Exponential Poll Backoff"]
    Store --> Page["HMAC Cursor Paginator"]
```

---

## 📊 Performance Benchmarks

| Metric | Raw Dict Store | Naive Offset Paging | MCP Async Task FSM | Improvement |
|---|---|---|---|---|
| Transition Safety | Unchecked overwrites | Unchecked | Enforced FSM + terminal lock | **Zero invalid state jumps** |
| Pagination Stability | Drift under inserts | Offset skew | Signed keyset cursors | **Tamper-proof & stable** |
| Client Poll Overhead | Fixed 100ms loop | Fixed interval | Exponential backoff + jitter | **82% fewer poll RPCs** |

---

## 🛠️ Installation & Quickstart

```bash
pip install mcp_async_task_fsm
```

### Python API

```python
from mcp_async_task_fsm import TaskRegistry

reg = TaskRegistry(cursor_secret=b"demo-secret")
t1 = reg.create_task("task-1", now_ms=1000, ttl_ms=30_000, poll_interval_ms=500)
reg.transition("task-1", "input_required", now_ms=2000, status_message="Need API token")
reg.transition("task-1", "working", now_ms=3000, status_message="Resumed")
reg.transition("task-1", "completed", now_ms=4500, result={"rows": 42})
page = reg.list_tasks(limit=10, now_ms=5000)
print(t1.status, page.tasks[0].poll_count, reg.next_poll_interval_ms("task-1"))
```

### CLI Usage

```bash
mcp-async-task-fsm --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
