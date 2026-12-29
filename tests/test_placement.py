from collections import Counter

import pytest

from shardlab.placement import SLOTS, HashRing, Modulo, Range, even_slots, plan_moves, slot_for

KEYS = [f"user-{i}" for i in range(20_000)]


def moved(before, after) -> float:
    return sum(before.shard_for(k) != after.shard_for(k) for k in KEYS) / len(KEYS)


def test_slot_is_stable_across_processes():
    # A literal, because a changed hash would silently strand all existing data.
    assert slot_for("user-1") == 392


def test_modulo_moves_most_keys_and_ring_moves_few():
    assert moved(Modulo(4), Modulo(5)) == pytest.approx(0.8, abs=0.02)
    assert moved(HashRing(4), HashRing(5)) == pytest.approx(0.2, abs=0.06)


def test_ring_only_moves_keys_to_the_new_shard():
    before, after = HashRing(4), HashRing(5)
    assert all(after.shard_for(k) in (before.shard_for(k), 4) for k in KEYS)


def test_range_boundaries():
    ranges = Range(["g", "p"])
    assert [ranges.shard_for(k) for k in ("a", "g", "o", "p", "z")] == [0, 1, 1, 2, 2]


@pytest.mark.parametrize("target", [range(5), range(3), [0, 1, 3], range(4), [7]])
def test_plan_is_balanced_and_minimal(target):
    owners = even_slots(4)
    moves = plan_moves(owners, target)
    after = owners | {slot: dst for slot, _, dst in moves}
    held = Counter(after.values())

    assert set(held) == set(target)
    assert max(held.values()) - min(held.values()) <= 1
    assert all(owners[slot] == src != dst for slot, src, dst in moves)
    # Minimal: only slots a shard must give up are moved.
    was = Counter(owners.values())
    assert len(moves) == sum(max(0, was[s] - held[s]) for s in was)
    assert len(after) == SLOTS
