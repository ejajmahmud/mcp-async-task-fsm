"""Core state machine, TTL manager, backoff calculator, and cursor paginator for MCP tasks."""
import base64
import hashlib
import hmac
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


TERMINAL_STATES: Set[str] = {"completed", "failed", "cancelled"}
ALL_STATES: Set[str] = {"working", "input_required"} | TERMINAL_STATES

ALLOWED_TRANSITIONS: Dict[str, Set[str]] = {
    "working": {"input_required", "completed", "failed", "cancelled"},
    "input_required": {"working", "completed", "failed", "cancelled"},
    "completed": set(),
    "failed": set(),
    "cancelled": set(),
}


class TaskError(ValueError):
    """Base error for MCP async task operations."""


class InvalidTransitionError(TaskError):
    """Raised when attempting a disallowed task state transition."""


class InvalidCursorError(TaskError):
    """Raised when a pagination cursor is malformed or fails HMAC verification."""


@dataclass(frozen=True)
class TaskTransition:
    """Immutable audit log entry for a task state change."""

    from_status: Optional[str]
    to_status: str
    at_ms: int
    status_message: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "from_status": self.from_status,
            "to_status": self.to_status,
            "at_ms": self.at_ms,
            "status_message": self.status_message,
        }


@dataclass
class TaskRecord:
    """Full MCP async task record."""

    task_id: str
    status: str
    created_at_ms: int
    last_updated_at_ms: int
    ttl_ms: int
    poll_interval_ms: int
    status_message: Optional[str] = None
    result: Optional[Any] = None
    error: Optional[str] = None
    poll_count: int = 0
    history: List[TaskTransition] = field(default_factory=list)

    @property
    def expires_at_ms(self) -> int:
        return self.created_at_ms + self.ttl_ms

    def to_dict(self) -> Dict[str, Any]:
        return {
            "taskId": self.task_id,
            "status": self.status,
            "createdAtMs": self.created_at_ms,
            "lastUpdatedAtMs": self.last_updated_at_ms,
            "ttl": self.ttl_ms,
            "pollInterval": self.poll_interval_ms,
            "statusMessage": self.status_message,
            "result": self.result,
            "error": self.error,
            "pollCount": self.poll_count,
            "history": [h.to_dict() for h in self.history],
        }


@dataclass(frozen=True)
class TaskPage:
    """Paginated response for MCP tasks/list."""

    tasks: List[TaskRecord]
    next_cursor: Optional[str]
    total_active_or_retained: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tasks": [t.to_dict() for t in self.tasks],
            "nextCursor": self.next_cursor,
            "total": self.total_active_or_retained,
        }


def compute_poll_backoff_ms(
    attempt: int,
    base_ms: int = 500,
    max_ms: int = 30_000,
    factor: float = 2.0,
    jitter_ratio: float = 0.15,
    jitter_seed: Optional[str] = None,
) -> int:
    """Compute bounded exponential polling backoff with deterministic optional jitter."""
    if base_ms <= 0 or max_ms < base_ms:
        raise TaskError("base_ms must be > 0 and max_ms >= base_ms.")
    if attempt < 0:
        raise TaskError("attempt must be >= 0.")

    raw = min(float(max_ms), float(base_ms) * (factor ** attempt))
    if jitter_ratio > 0 and jitter_seed is not None:
        digest = hashlib.sha256(f"{jitter_seed}:{attempt}".encode("utf-8")).digest()
        unit = int.from_bytes(digest[:4], "big") / float(0xFFFFFFFF)
        delta = (unit * 2.0 - 1.0) * jitter_ratio * raw
        raw = max(float(base_ms), min(float(max_ms), raw + delta))
    return int(round(raw))


class TaskRegistry:
    """Manages MCP async task lifecycles, TTL expiration, backoff, and cursor paging."""

    def __init__(
        self,
        cursor_secret: bytes = b"mcp-task-cursor-key",
        default_ttl_ms: int = 60_000,
        base_poll_ms: int = 500,
        max_poll_ms: int = 30_000,
    ) -> None:
        self._secret = cursor_secret
        self._default_ttl_ms = default_ttl_ms
        self._base_poll_ms = base_poll_ms
        self._max_poll_ms = max_poll_ms
        self._tasks: Dict[str, TaskRecord] = {}

    def create_task(
        self,
        task_id: str,
        now_ms: int,
        ttl_ms: Optional[int] = None,
        poll_interval_ms: Optional[int] = None,
        status_message: Optional[str] = None,
    ) -> TaskRecord:
        if not task_id or not isinstance(task_id, str):
            raise TaskError("task_id must be a non-empty string.")
        if task_id in self._tasks:
            raise TaskError(f"Task '{task_id}' already exists.")
        effective_ttl = self._default_ttl_ms if ttl_ms is None else ttl_ms
        if effective_ttl <= 0:
            raise TaskError("ttl_ms must be > 0.")
        initial_poll = self._base_poll_ms if poll_interval_ms is None else poll_interval_ms
        record = TaskRecord(
            task_id=task_id,
            status="working",
            created_at_ms=now_ms,
            last_updated_at_ms=now_ms,
            ttl_ms=effective_ttl,
            poll_interval_ms=initial_poll,
            status_message=status_message,
            history=[TaskTransition(None, "working", now_ms, status_message)],
        )
        self._tasks[task_id] = record
        return record

    def _apply_expiry_if_needed(self, record: TaskRecord, now_ms: int) -> None:
        if record.status not in TERMINAL_STATES and now_ms >= record.expires_at_ms:
            prev = record.status
            record.status = "failed"
            record.last_updated_at_ms = now_ms
            record.error = "Task TTL expired before completion."
            record.status_message = "Expired due to TTL"
            record.history.append(TaskTransition(prev, "failed", now_ms, record.status_message))

    def sweep_expired(self, now_ms: int) -> List[str]:
        expired: List[str] = []
        for task_id, rec in self._tasks.items():
            before = rec.status
            self._apply_expiry_if_needed(rec, now_ms)
            if before != rec.status:
                expired.append(task_id)
        return expired

    def get_task(self, task_id: str, now_ms: Optional[int] = None, count_poll: bool = False) -> TaskRecord:
        rec = self._tasks.get(task_id)
        if rec is None:
            raise TaskError(f"Unknown task '{task_id}'.")
        if now_ms is not None:
            self._apply_expiry_if_needed(rec, now_ms)
        if count_poll:
            rec.poll_count += 1
            rec.poll_interval_ms = self.next_poll_interval_ms(task_id)
        return rec

    def next_poll_interval_ms(self, task_id: str) -> int:
        rec = self._tasks.get(task_id)
        if rec is None:
            raise TaskError(f"Unknown task '{task_id}'.")
        if rec.status in TERMINAL_STATES:
            return 0
        return compute_poll_backoff_ms(
            attempt=rec.poll_count,
            base_ms=self._base_poll_ms,
            max_ms=self._max_poll_ms,
            jitter_seed=task_id,
        )

    def transition(
        self,
        task_id: str,
        to_status: str,
        now_ms: int,
        status_message: Optional[str] = None,
        result: Optional[Any] = None,
        error: Optional[str] = None,
    ) -> TaskRecord:
        if to_status not in ALL_STATES:
            raise InvalidTransitionError(f"Unknown target status '{to_status}'.")
        rec = self.get_task(task_id, now_ms=now_ms)
        if to_status not in ALLOWED_TRANSITIONS[rec.status]:
            raise InvalidTransitionError(
                f"Illegal transition '{rec.status}' -> '{to_status}' for task '{task_id}'."
            )
        prev = rec.status
        rec.status = to_status
        rec.last_updated_at_ms = now_ms
        if status_message is not None:
            rec.status_message = status_message
        if to_status == "completed":
            rec.result = result
        if to_status in ("failed", "cancelled"):
            rec.error = error or status_message or f"Task {to_status}"
        rec.history.append(TaskTransition(prev, to_status, now_ms, status_message))
        return rec

    def cancel_task(self, task_id: str, now_ms: int, reason: str = "Cancelled by client") -> TaskRecord:
        return self.transition(task_id, "cancelled", now_ms=now_ms, status_message=reason, error=reason)

    def _encode_cursor(self, sort_key: Tuple[int, str]) -> str:
        payload = json.dumps({"c": sort_key[0], "id": sort_key[1]}, separators=(",", ":")).encode("utf-8")
        sig = hmac.new(self._secret, payload, hashlib.sha256).digest()[:12]
        raw = payload + b"." + base64.urlsafe_b64encode(sig)
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    def _decode_cursor(self, cursor: str) -> Tuple[int, str]:
        try:
            padded = cursor + "=" * (-len(cursor) % 4)
            raw = base64.urlsafe_b64decode(padded.encode("ascii"))
            payload, sig_b64 = raw.rsplit(b".", 1)
            expected_sig = hmac.new(self._secret, payload, hashlib.sha256).digest()[:12]
            actual_sig = base64.urlsafe_b64decode(sig_b64)
            if not hmac.compare_digest(expected_sig, actual_sig):
                raise InvalidCursorError("Cursor signature mismatch.")
            data = json.loads(payload.decode("utf-8"))
            return (int(data["c"]), str(data["id"]))
        except InvalidCursorError:
            raise
        except Exception as exc:
            raise InvalidCursorError(f"Malformed cursor: {exc}") from exc

    def list_tasks(
        self,
        cursor: Optional[str] = None,
        limit: int = 20,
        status_filter: Optional[str] = None,
        now_ms: Optional[int] = None,
    ) -> TaskPage:
        if limit <= 0 or limit > 200:
            raise TaskError("limit must be between 1 and 200.")
        if now_ms is not None:
            self.sweep_expired(now_ms)

        items = sorted(self._tasks.values(), key=lambda r: (r.created_at_ms, r.task_id))
        if status_filter is not None:
            if status_filter not in ALL_STATES:
                raise TaskError(f"Unknown status_filter '{status_filter}'.")
            items = [r for r in items if r.status == status_filter]

        total = len(items)
        if cursor is not None:
            after_key = self._decode_cursor(cursor)
            items = [r for r in items if (r.created_at_ms, r.task_id) > after_key]

        page_items = items[:limit]
        next_cursor = None
        if len(items) > limit and page_items:
            last = page_items[-1]
            next_cursor = self._encode_cursor((last.created_at_ms, last.task_id))
        return TaskPage(tasks=page_items, next_cursor=next_cursor, total_active_or_retained=total)
