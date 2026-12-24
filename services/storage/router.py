"""Deterministic partition routing for AETHER events."""

VIRTUAL_PARTITIONS = 64


def fnv1a32(data: bytes) -> int:
    value = 0x811C9DC5
    for byte in data:
        value = ((value ^ byte) * 0x01000193) & 0xFFFFFFFF
    return value


def virtual_partition(key: str) -> int:
    return fnv1a32(key.encode()) % VIRTUAL_PARTITIONS


def shard_for(key: str, shards: int) -> int:
    return virtual_partition(key) % shards
