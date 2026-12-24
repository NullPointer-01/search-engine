import hashlib
import math


def content_hash(body: str) -> str | None:
    text = body.strip()
    if not text:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class BloomFilter:
    def __init__(self, expected_items, false_positive_rate=0.01):
        if expected_items <= 0:
            raise ValueError("expected_items must be positive")
        if not 0 < false_positive_rate < 1:
            raise ValueError("false_positive_rate must be between 0 and 1")

        self.expected_items = expected_items
        self.false_positive_rate = false_positive_rate

        # Calculate optimal bit array size (m)
        self.size = math.ceil(
            -(expected_items * math.log(false_positive_rate))
            / (math.log(2) ** 2),
        )

        # Calculate optimal number of hash functions (k)
        self.num_hashes = max(
            1, round((self.size / expected_items) * math.log(2)),
        )

        # Allocate bit array
        self.bit_array = bytearray(
            math.ceil(self.size / 8),
        )

    def _hashes(self, item):
        digest = hashlib.sha256(
            item.encode("utf-8"),
        ).digest()

        h1 = int.from_bytes(digest[:16], "big")
        # Step must be non-zero mod size, else all k positions collide
        h2 = int.from_bytes(digest[16:], "big") % max(self.size - 1, 1) + 1

        # Generate k positions using double hashing
        for i in range(self.num_hashes):
            yield (h1 + i * h2) % self.size

    def _set_bit(self, position):
        byte_index = position // 8
        bit_index = position % 8

        self.bit_array[byte_index] |= (1 << bit_index)

    def _check_bit(self, position):
        byte_index = position // 8
        bit_index = position % 8

        # Returns true if bit is set
        return (self.bit_array[byte_index] & (1 << bit_index)) != 0

    def add(self, item):
        for position in self._hashes(item):
            self._set_bit(position)

    def contains(self, item):
        for position in self._hashes(item):
            if not self._check_bit(position):
                return False

        return True
