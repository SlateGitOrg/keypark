"""A durable dead-letter queue: it outlives consumer restarts."""

from dataclasses import dataclass

from keypark.log import Record

OPEN = "open"  # waiting for an operator
REPLAYING = "replaying"  # an operator asked for a replay; not applied yet
SKIPPED = "skipped"  # an operator gave the message up
RESOLVED = "resolved"  # replayed and applied


@dataclass
class DlqEntry:
    record: Record
    error_class: str
    reason: str
    attempts: int
    dead_lettered_at: float
    status: str = OPEN

    @property
    def control_id(self) -> str:
        return self.record.control_id


class DeadLetterQueue:
    def __init__(self) -> None:
        self._entries: dict[str, DlqEntry] = {}

    def add(
        self, record: Record, *, error_class: str, reason: str, attempts: int, now: float
    ) -> DlqEntry:
        entry = self._entries.get(record.control_id)
        if entry is None:
            entry = DlqEntry(record, error_class, reason, attempts, now)
            self._entries[record.control_id] = entry
        else:
            entry.error_class, entry.reason = error_class, reason
            entry.attempts, entry.dead_lettered_at, entry.status = attempts, now, OPEN
        return entry

    def get(self, control_id: str) -> DlqEntry:
        return self._entries[control_id]

    def status(self, control_id: str) -> str | None:
        entry = self._entries.get(control_id)
        return entry.status if entry else None

    def entries(self) -> list[DlqEntry]:
        return sorted(self._entries.values(), key=lambda e: e.record.seq)

    def pending(self) -> list[DlqEntry]:
        """Entries still waiting for an operator, in feed order."""
        return [e for e in self.entries() if e.status == OPEN]

    def _move(self, control_id: str, expect: str, new: str) -> DlqEntry:
        entry = self._entries[control_id]
        if entry.status != expect:
            raise ValueError(f"{control_id} is {entry.status}, expected {expect}")
        entry.status = new
        return entry

    def mark_replaying(self, control_id: str) -> DlqEntry:
        return self._move(control_id, OPEN, REPLAYING)

    def mark_skipped(self, control_id: str) -> DlqEntry:
        return self._move(control_id, OPEN, SKIPPED)

    def mark_resolved(self, control_id: str) -> DlqEntry:
        return self._move(control_id, REPLAYING, RESOLVED)

    def reopen_replaying(self) -> None:
        """After a restart a replay that had not finished goes back to the operator."""
        for entry in self._entries.values():
            if entry.status == REPLAYING:
                entry.status = OPEN

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, control_id: str) -> bool:
        return control_id in self._entries
