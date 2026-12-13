"""Deterministic, split RNG streams — ADR-0003.

Every random draw derives from seed + device_index + stream_name so that
adding a metric or anomaly stream never reshuffles other streams' draws.
"""
from __future__ import annotations

import hashlib
import random


def stream(seed: int, device_index: int, name: str) -> random.Random:
    key = f"{seed}:{device_index}:{name}".encode()
    derived = int.from_bytes(hashlib.sha256(key).digest()[:8], "big")
    return random.Random(derived)


def select_devices(seed: int, candidates: list[int], selector: dict) -> set[int]:
    """Deterministically pick device indices from candidates.

    selector keys: pct (0-100 of candidates) or explicit 'indices'.
    Deterministic by seed + selector content so the same scenario always
    picks the same slice.
    """
    if "indices" in selector:
        return set(selector["indices"]) & set(candidates)
    pct = float(selector.get("pct", 100))
    if pct >= 100:
        return set(candidates)
    key = f"{seed}:select:{sorted(selector.items())}".encode()
    r = random.Random(int.from_bytes(hashlib.sha256(key).digest()[:8], "big"))
    n = max(1, round(len(candidates) * pct / 100))
    return set(r.sample(candidates, min(n, len(candidates))))
