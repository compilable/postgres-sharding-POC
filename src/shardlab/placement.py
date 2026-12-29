"""Ways to decide which shard a key lives on.

The live system uses the slot approach (`slot_for` plus a stored slot -> shard map).
The other strategies are here so `shardlab compare` can measure them side by side.
"""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from collections.abc import Mapping, Sequence
from hashlib import blake2b
from typing import Protocol

SLOTS = 1024  # Fixed forever: changing it would rehash every key.


def stable_hash(key: str) -> int:
    """A 64-bit hash that is the same in every process.

    Python's built-in hash() is randomised per process for strings, so two app servers
    would disagree about where a user lives.
    """
    return int.from_bytes(blake2b(key.encode(), digest_size=8).digest(), "big")


def slot_for(key: str) -> int:
    return stable_hash(key) % SLOTS


class Strategy(Protocol):
    def shard_for(self, key: str) -> int: ...


class Modulo:
    """hash(key) % N. Even, simple, and nearly every key moves when N changes."""

    def __init__(self, shards: int) -> None:
        self.shards = shards

    def shard_for(self, key: str) -> int:
        return stable_hash(key) % self.shards


class Range:
    """Sorted split points. Great for range scans, prone to hot spots on ordered keys."""

    def __init__(self, split_points: Sequence[str]) -> None:
        self.split_points = sorted(split_points)

    def shard_for(self, key: str) -> int:
        return bisect_right(self.split_points, key)


class HashRing:
    """Consistent hashing. Virtual nodes smooth out the otherwise uneven arcs."""

    def __init__(self, shards: int, vnodes: int = 128) -> None:
        points = sorted(
            (stable_hash(f"shard-{s}#{v}"), s) for s in range(shards) for v in range(vnodes)
        )
        self._hashes = [h for h, _ in points]
        self._owners = [s for _, s in points]

    def shard_for(self, key: str) -> int:
        return self._owners[bisect_right(self._hashes, stable_hash(key)) % len(self._owners)]


class SlotMap:
    """hash(key) % 1024 gives a slot; a lookup table gives the slot's shard."""

    def __init__(self, owners: Mapping[int, int]) -> None:
        self.owners = dict(owners)

    def shard_for(self, key: str) -> int:
        return self.owners[slot_for(key)]


def even_slots(shards: int) -> dict[int, int]:
    return {slot: slot % shards for slot in range(SLOTS)}


def plan_moves(owners: Mapping[int, int], shards: Sequence[int]) -> list[tuple[int, int, int]]:
    """The fewest (slot, source, target) moves that spread slots evenly over `shards`.

    A shard that owns slots but is missing from `shards` is drained completely.
    """
    held = Counter(owners.values())
    base, extra = divmod(len(owners), len(shards))
    # Shards that already hold the most get the spare slots, so those slots stay put.
    ranked = sorted(shards, key=lambda s: (-held[s], s))
    quota = {shard: base + (i < extra) for i, shard in enumerate(ranked)}

    surplus: list[tuple[int, int]] = []
    kept: Counter[int] = Counter()
    for slot, shard in sorted(owners.items()):
        if kept[shard] < quota.get(shard, 0):
            kept[shard] += 1
        else:
            surplus.append((slot, shard))

    room = [shard for shard in shards for _ in range(quota[shard] - kept[shard])]
    return [(slot, src, dst) for (slot, src), dst in zip(surplus, room, strict=True)]
