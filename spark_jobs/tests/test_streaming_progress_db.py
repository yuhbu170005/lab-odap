import unittest

from streaming_progress_db import has_reached_target_offsets


class StreamingProgressTests(unittest.TestCase):
    def test_inclusive_progress_reaches_exclusive_end_offset(self) -> None:
        self.assertTrue(
            has_reached_target_offsets(
                processed_max_offsets={0: 9, 1: 4},
                target_end_offsets={0: 10, 1: 5},
            )
        )

    def test_waits_until_every_partition_reaches_target(self) -> None:
        self.assertFalse(
            has_reached_target_offsets(
                processed_max_offsets={0: 9, 1: 3},
                target_end_offsets={0: 10, 1: 5},
            )
        )

    def test_empty_partition_does_not_require_a_progress_row(self) -> None:
        self.assertTrue(
            has_reached_target_offsets(
                processed_max_offsets={},
                target_end_offsets={0: 0},
            )
        )

    def test_rejects_negative_end_offsets(self) -> None:
        with self.assertRaisesRegex(ValueError, "cannot be negative"):
            has_reached_target_offsets({}, {0: -1})


if __name__ == "__main__":
    unittest.main()
