import pytest

from services.storage.router import VIRTUAL_PARTITIONS, fnv1a32, shard_for, virtual_partition


@pytest.mark.parametrize("key,expected", [("", 0x811C9DC5), ("a", 0xE40C292C), ("foobar", 0xBF9CF968)])
def test_hash_vectors(key, expected):
    assert fnv1a32(key.encode()) == expected
    assert virtual_partition(key) == expected % VIRTUAL_PARTITIONS


def test_keys_spread_over_shards():
    counts = [0, 0]
    for i in range(1000):
        counts[shard_for(f"customer-{i}", 2)] += 1
    assert min(counts) > 350
