import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from mcp_async_task_fsm import (
    InvalidCursorError,
    InvalidTransitionError,
    TaskError,
    TaskRegistry,
    compute_poll_backoff_ms,
)
from mcp_async_task_fsm.cli import main


class TestMcpAsyncTaskFsm(unittest.TestCase):
    def test_valid_lifecycle_transitions(self):
        reg = TaskRegistry()
        reg.create_task("t1", now_ms=100)
        reg.transition("t1", "input_required", now_ms=200, status_message="Need confirmation")
        reg.transition("t1", "working", now_ms=300)
        rec = reg.transition("t1", "completed", now_ms=400, result={"done": True})
        self.assertEqual(rec.status, "completed")
        self.assertEqual(len(rec.history), 4)
        self.assertEqual(rec.result, {"done": True})

    def test_terminal_state_blocks_further_transitions(self):
        reg = TaskRegistry()
        reg.create_task("t1", now_ms=100)
        reg.cancel_task("t1", now_ms=200)
        with self.assertRaises(InvalidTransitionError):
            reg.transition("t1", "working", now_ms=300)

    def test_ttl_expiration_sweep_and_on_get(self):
        reg = TaskRegistry(default_ttl_ms=1000)
        reg.create_task("t-exp", now_ms=100)
        reg.create_task("t-ok", now_ms=500)
        expired = reg.sweep_expired(now_ms=1200)
        self.assertEqual(expired, ["t-exp"])
        self.assertEqual(reg.get_task("t-exp").status, "failed")
        self.assertEqual(reg.get_task("t-ok", now_ms=1200).status, "working")

    def test_exponential_backoff_progression_and_cap(self):
        vals = [
            compute_poll_backoff_ms(i, base_ms=500, max_ms=4000, jitter_ratio=0.0)
            for i in range(6)
        ]
        self.assertEqual(vals, [500, 1000, 2000, 4000, 4000, 4000])
        jittered = compute_poll_backoff_ms(2, base_ms=500, max_ms=4000, jitter_ratio=0.2, jitter_seed="t1")
        self.assertGreaterEqual(jittered, 1600)
        self.assertLessEqual(jittered, 2400)

    def test_cursor_pagination_and_tamper_detection(self):
        reg = TaskRegistry(cursor_secret=b"secret-key")
        for idx in range(5):
            reg.create_task(f"t-{idx}", now_ms=1000 + idx * 10)

        p1 = reg.list_tasks(limit=2)
        self.assertEqual([t.task_id for t in p1.tasks], ["t-0", "t-1"])
        self.assertIsNotNone(p1.next_cursor)

        p2 = reg.list_tasks(cursor=p1.next_cursor, limit=2)
        self.assertEqual([t.task_id for t in p2.tasks], ["t-2", "t-3"])

        p3 = reg.list_tasks(cursor=p2.next_cursor, limit=2)
        self.assertEqual([t.task_id for t in p3.tasks], ["t-4"])
        self.assertIsNone(p3.next_cursor)

        tampered = p1.next_cursor[:-2] + "AA"
        with self.assertRaises(InvalidCursorError):
            reg.list_tasks(cursor=tampered, limit=2)

    def test_invalid_inputs_raise_task_error(self):
        reg = TaskRegistry()
        with self.assertRaises(TaskError):
            reg.create_task("", now_ms=100)
        reg.create_task("dup", now_ms=100)
        with self.assertRaises(TaskError):
            reg.create_task("dup", now_ms=200)

    def test_cli_demo_and_input(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertTrue(out["demo"])
        statuses = {t["taskId"]: t["status"] for t in out["page"]["tasks"]}
        self.assertEqual(statuses["job-01"], "completed")
        self.assertEqual(statuses["job-02"], "failed")

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "ops.json"
            p.write_text(json.dumps([{"op": "create", "taskId": "x1", "nowMs": 10}]), encoding="utf-8")
            out2 = io.StringIO()
            with redirect_stdout(out2):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out2.getvalue())["page"]["tasks"][0]["taskId"], "x1")


if __name__ == "__main__":
    unittest.main()
