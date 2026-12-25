import hashlib
import heapq
import json
import time
from collections import defaultdict
from dataclasses import dataclass
from operator import attrgetter
from pathlib import Path

from .engine import BookEngine
from .model import Event, RawRecord, canonical
from .normalize import Normalizer


def merge_partitions(records, raw=False):
    partition = attrgetter("topic", "partition") if raw else attrgetter("source_topic", "source_partition")
    cursor = attrgetter("offset") if raw else attrgetter("source_offset", "subevent_index")
    groups = defaultdict(list)
    for record in records:
        groups[partition(record)].append(record)

    # Compare only partition heads. Receive times can regress within a partition.
    heap = []
    for key, values in groups.items():
        values.sort(key=cursor)
        stream = iter(values)
        record = next(stream)
        heap.append((record.recv_ts_ns, key, record, stream))
    heapq.heapify(heap)
    while heap:
        _, key, record, stream = heap[0]
        yield record
        following = next(stream, None)
        if following is None:
            heapq.heappop(heap)
        else:
            heapq.heapreplace(heap, (following.recv_ts_ns, key, following, stream))


def normalized_raw(records):
    normalizer = Normalizer()
    for raw in merge_partitions(records, raw=True):
        normalizer, events, _ = normalizer.apply_safe(raw)
        yield from events


@dataclass
class ReplayResult:
    states: list[dict]
    violations: list[dict]
    engine: BookEngine
    initial_checkpoint: dict
    selected_events: list[Event]

    def _lines(self):
        for state in self.states:
            yield canonical(state) + b"\n"

    @property
    def output(self):
        return b"".join(self._lines())

    @property
    def sha256(self):
        return self._digest()

    def _digest(self, stream=None):
        digest = hashlib.sha256()
        for line in self._lines():
            digest.update(line)
            if stream is not None:
                stream.write(line)
        return digest.hexdigest()

    def write(self, path):
        with Path(path).open("wb") as stream:
            return self._digest(stream)


def replay(events, start=0, end=(1 << 63) - 1, speed="max", checkpoint=None):
    if end <= start:
        raise ValueError("end_must_follow_start")
    multiplier = None if speed == "max" else float(str(speed).rstrip("x"))
    if multiplier is not None and multiplier <= 0:
        raise ValueError("speed_must_be_positive")
    engine = BookEngine.restore(checkpoint) if checkpoint else BookEngine()
    states, violations, selected = [], [], []
    initial = None
    last_ts = None
    closed_partitions = set()
    entered_partitions = set()
    for event in events:
        partition = event.source_topic, event.source_partition
        if partition in closed_partitions:
            continue
        if event.recv_ts_ns >= end:
            closed_partitions.add(partition)
            continue
        in_window = event.recv_ts_ns >= start
        if not in_window and partition in entered_partitions:
            raise ValueError("window_start_crossed_by_clock_regression")
        if event.event_kind == "delta" and event.key not in engine.books:
            raise ValueError(f"missing_start_state:{event.key}")
        if in_window:
            entered_partitions.add(partition)
            if initial is None:
                initial = engine.checkpoint()
            if multiplier is not None and last_ts is not None:
                time.sleep(min(60, max(0, event.recv_ts_ns - last_ts) / 1e9 / multiplier))
            last_ts = event.recv_ts_ns
            selected.append(event)
        state, errors = engine.apply(event)
        if in_window:
            if state is not None:
                states.append(state)
            violations.extend(errors)
    return ReplayResult(states, violations, engine, initial if initial is not None else engine.checkpoint(), selected)


def read_jsonl(path, raw=False):
    cls = RawRecord if raw else Event
    with Path(path).open() as stream:
        return [cls.model_validate_json(line) for line in stream if line.strip()]


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def import_events(path):
    path = Path(path)
    manifest_path = path.with_name(path.name + ".manifest.json")
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    if manifest.get("sha256") and file_sha256(path) != manifest["sha256"]:
        raise ValueError("export_checksum_mismatch")
    return read_jsonl(path), manifest.get("initial_checkpoint", {})
