"""Metric value generators driven by scenario time + split RNG streams."""
from __future__ import annotations

import math
import random

from .config import MetricProfile


class MetricGenerator:
    """One metric's value stream for one device."""

    def __init__(self, profile: MetricProfile, rng: random.Random):
        self.p = profile
        self.rng = rng
        self._walk = profile.base

    def next(self, scenario_ts: float) -> float:
        p = self.p
        if p.profile == "constant":
            v = p.base
        elif p.profile == "gaussian":
            v = self.rng.gauss(p.base, p.noise or 1.0)
        elif p.profile == "sine":
            v = p.base + p.amplitude * math.sin(
                2 * math.pi * scenario_ts / p.period_seconds
            )
            v += self.rng.gauss(0, p.noise)
        elif p.profile == "random_walk":
            self._walk += self.rng.gauss(0, p.noise or 1.0)
            v = self._walk
        elif p.profile == "drift":
            v = p.base + p.drift_per_hour * (scenario_ts / 3600.0)
            v += self.rng.gauss(0, p.noise)
        else:
            v = p.base + self.rng.gauss(0, p.noise)
        if p.bounds:
            v = max(p.bounds[0], min(p.bounds[1], v))
            if p.profile == "random_walk":
                self._walk = v
        return round(v, 4)
