"""An in-process append-only partitioned log with a committed offset per partition."""

import zlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Record:
    partition: int
    offset: int
    key: str
    control_id: str
    value: str
    timestamp: float
    seq: int  # position in the whole feed, across partitions


class PartitionedLog:
    def __init__(self, partitions: int = 4) -> None:
        if partitions < 1:
            raise ValueError("a log needs at least one partition")
        self._parts: list[list[Record]] = [[] for _ in range(partitions)]
        self._feed: list[Record] = []
        self._by_id: dict[str, Record] = {}
        self.committed: list[int] = [0] * partitions

    @property
    def partitions(self) -> int:
        return len(self._parts)

    def partition_for(self, key: str) -> int:
        return zlib.crc32(key.encode()) % len(self._parts)

    def append(self, key: str, control_id: str, value: str, timestamp: float) -> Record:
        if control_id in self._by_id:
            raise ValueError(f"duplicate control id {control_id}")
        if self._feed and timestamp < self._feed[-1].timestamp:
            raise ValueError("records must be appended in time order")
        part = self.partition_for(key)
        record = Record(
            part, len(self._parts[part]), key, control_id, value, timestamp, len(self._feed)
        )
        self._parts[part].append(record)
        self._feed.append(record)
        self._by_id[control_id] = record
        return record

    def end_offset(self, partition: int) -> int:
        return len(self._parts[partition])

    def fetch(
        self, partition: int, offset: int, until: float, limit: int | None = None
    ) -> list[Record]:
        """Records from ``offset`` that have arrived by simulated time ``until``."""
        records = self._parts[partition]
        out: list[Record] = []
        i = offset
        while i < len(records) and records[i].timestamp <= until:
            if limit is not None and len(out) >= limit:
                break
            out.append(records[i])
            i += 1
        return out

    def arrival_at(self, partition: int, offset: int) -> float | None:
        """When the record at ``offset`` arrives (None past the end of the partition)."""
        records = self._parts[partition]
        return records[offset].timestamp if offset < len(records) else None

    def commit(self, partition: int, offset: int) -> None:
        if offset < self.committed[partition]:
            raise ValueError("committed offsets never move back")
        if offset > len(self._parts[partition]):
            raise ValueError("cannot commit past the end of the partition")
        self.committed[partition] = offset

    def get(self, control_id: str) -> Record:
        return self._by_id[control_id]

    def feed_order(self) -> list[Record]:
        return list(self._feed)

    def __len__(self) -> int:
        return len(self._feed)
