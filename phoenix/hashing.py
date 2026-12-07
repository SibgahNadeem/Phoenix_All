"""64-bit hashing used by the ring, the Merkle trees and the index buckets."""
import hashlib

RING_BITS = 64
RING_SIZE = 1 << RING_BITS
RING_MASK = RING_SIZE - 1


def h64(s: str) -> int:
    """First 8 bytes of SHA-1 as an unsigned 64-bit integer."""
    return int.from_bytes(hashlib.sha1(s.encode("utf-8")).digest()[:8], "big")


def in_range(h: int, start: int, end: int) -> bool:
    """True if h lies in the ring interval (start, end] (clockwise, wrapping).

    start == end denotes the whole ring."""
    if start == end:
        return True
    if start < end:
        return start < h <= end
    return h > start or h <= end


def range_width(start: int, end: int) -> int:
    w = (end - start) & RING_MASK
    return RING_SIZE if w == 0 else w
