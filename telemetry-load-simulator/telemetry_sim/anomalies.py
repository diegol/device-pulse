"""Composable anomaly injection — see spec Configuration example."""
from __future__ import annotations

from .config import Anomaly
from .rng import select_devices


class AnomalyEngine:
    def __init__(self, anomalies: list[Anomaly], seed: int, devices: list):
        self.anomalies = anomalies
        all_idx = list(range(len(devices)))
        self.selected: list[set[int]] = []
        for a in anomalies:
            candidates = all_idx
            if "site_tag" in a.selector:
                candidates = [i for i in candidates if devices[i].site_tag == a.selector["site_tag"]]
            if "device_type" in a.selector:
                candidates = [i for i in candidates if devices[i].device_type == a.selector["device_type"]]
            self.selected.append(select_devices(seed, candidates, a.selector))
        self._last_fire: dict[int, float] = {}

    def applies(self, idx: int, device_index: int, ts: float) -> bool:
        a = self.anomalies[idx]
        if device_index not in self.selected[idx]:
            return False
        if ts < a.start:
            return False
        return not (a.duration is not None and ts > a.start + a.duration)

    def periodic(self, idx: int, ts: float) -> bool:
        """For 'every'-style anomalies — fires at most once per interval."""
        a = self.anomalies[idx]
        if a.every is None:
            return True
        last = self._last_fire.get(idx)
        if last is None or ts - last >= a.every:
            self._last_fire[idx] = ts
            return True
        return False

    def suppressed(self, device_index: int, ts: float) -> bool:
        """silence anomaly — device stops emitting for the window."""
        for i, a in enumerate(self.anomalies):
            if a.type == "silence" and self.applies(i, device_index, ts):
                return True
        return False

    def overrides(self, device_index: int, ts: float) -> dict[str, float]:
        """sustained_breach / spike — force metric values."""
        out = {}
        for i, a in enumerate(self.anomalies):
            if a.type in ("sustained_breach", "spike") and a.metric and self.applies(i, device_index, ts):
                out[a.metric] = a.value
        return out

    def seq_skip(self, device_index: int, ts: float) -> int:
        """seq_gap anomaly — number of seq values to skip this tick."""
        for i, a in enumerate(self.anomalies):
            if a.type == "seq_gap" and self.applies(i, device_index, ts) and self.periodic(i, ts):
                return a.skip
        return 0

    def delay_seconds(self, device_index: int, ts: float) -> float:
        """out_of_order anomaly — extra scenario-time delay before release."""
        for i, a in enumerate(self.anomalies):
            if a.type == "out_of_order" and self.applies(i, device_index, ts):
                return a.delay_seconds
        return 0.0

    def burst_backlog(self, device_index: int, ts: float) -> int:
        """burst anomaly — number of backlog samples to flush this tick."""
        for i, a in enumerate(self.anomalies):
            if a.type == "burst" and self.applies(i, device_index, ts) and self.periodic(i, ts):
                return a.backlog_samples
        return 0

    def malformed_rate(self, device_index: int, ts: float) -> float:
        """malformed anomaly — probability [0..1] this sample is corrupted."""
        for i, a in enumerate(self.anomalies):
            if a.type == "malformed" and self.applies(i, device_index, ts):
                # emit_interval-scaled probability: rate_per_minute -> per-sample
                return a.rate_per_minute
        return 0.0
