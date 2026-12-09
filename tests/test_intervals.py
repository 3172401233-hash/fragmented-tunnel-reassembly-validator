"""Deterministic overlap reconciliation guarantees."""

import itertools
import random

from reassembly.intervals import IntervalMap


def build(pieces):
    coverage = IntervalMap.empty()
    conflicts = []
    for offset, payload in pieces:
        _, new_conflicts = coverage.insert(offset, payload)
        conflicts.extend(new_conflicts)
    return coverage, conflicts


def test_disjoint_ordered_intervals_basic():
    coverage, _ = build([(0, b"ab"), (2, b"cd"), (4, b"ef")])
    assert coverage.starts == [0, 2, 4]
    assert coverage.ends == [2, 4, 6]
    assert coverage.is_contiguous()
    assert coverage.contiguous_bytes() == b"abcdef"


def test_gap_means_not_contiguous_and_no_delivery_bytes():
    coverage, _ = build([(0, b"ab"), (4, b"ef")])
    assert not coverage.is_contiguous()
    assert coverage.covered_length() == 4


def test_overlapping_first_writer_wins_never_overwritten():
    coverage, conflicts = build(
        [(0, b"abcdef"), (2, b"XXYY")]
    )
    # Original bytes at positions 2..5 survive; the later writer loses.
    assert coverage.contiguous_bytes() == b"abcdef"
    assert conflicts == [(2, b"cdef", b"XXYY")]


def test_partial_overlap_keeps_both_ranges():
    coverage, _ = build([(0, b"abcd"), (3, b"defg")])
    assert coverage.contiguous_bytes() == b"abcdefg"


def test_same_fragment_set_stable_under_all_arrival_orders():
    pieces = [
        (0, b"abc"),
        (2, b"cde"),
        (4, b"efg"),
        (1, b"bcd"),
        (6, b"ghi"),
    ]
    reference_coverage, reference_conflicts = build(pieces)
    reference_bytes = reference_coverage.contiguous_bytes()

    for permutation in itertools.permutations(pieces):
        coverage, conflicts = build(list(permutation))
        assert coverage.contiguous_bytes() == reference_bytes
        assert sorted(conflicts) == sorted(reference_conflicts)


def test_pure_duplicate_adds_zero_bytes():
    coverage, _ = build([(0, b"abc"), (0, b"abc")])
    assert coverage.covered_length() == 3


def test_random_fragmentation_reconstructs_original():
    rng = random.Random(7)
    original = bytes(rng.randrange(256) for _ in range(500))

    # Build a set of overlapping windows that collectively cover everything.
    windows = []
    offset = 0
    while offset < len(original):
        length = rng.randrange(20, 80)
        end = min(len(original), offset + length)
        windows.append((offset, original[offset:end]))
        offset = end
    rng.shuffle(windows)

    coverage, conflicts = build(windows)
    assert coverage.is_contiguous()
    assert coverage.contiguous_bytes() == original
    # Windows were sliced from the same bytes, so no content conflicts.
    assert conflicts == []
