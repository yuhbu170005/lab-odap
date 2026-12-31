import unittest

from app_config_db import DEFAULT_ANALYSIS_CONFIG, validate_analysis_config


class AnalysisConfigValidationTests(unittest.TestCase):
    def test_accepts_default_thresholds(self) -> None:
        self.assertEqual(
            DEFAULT_ANALYSIS_CONFIG,
            validate_analysis_config(DEFAULT_ANALYSIS_CONFIG),
        )

    def test_rejects_non_positive_burst_window(self) -> None:
        values = {**DEFAULT_ANALYSIS_CONFIG, "burst_window_minutes": 0}
        with self.assertRaisesRegex(ValueError, "positive integer"):
            validate_analysis_config(values)

    def test_rejects_burst_count_below_two(self) -> None:
        values = {**DEFAULT_ANALYSIS_CONFIG, "burst_min_transactions": 1}
        with self.assertRaisesRegex(ValueError, "greater than or equal to 2"):
            validate_analysis_config(values)

    def test_rejects_percentiles_outside_open_unit_interval(self) -> None:
        for percentile in (0, 1, -0.1, 1.1):
            with self.subTest(percentile=percentile):
                values = {**DEFAULT_ANALYSIS_CONFIG, "large_amount_percentile": percentile}
                with self.assertRaisesRegex(ValueError, "strictly between 0 and 1"):
                    validate_analysis_config(values)

    def test_rejects_missing_or_unknown_keys(self) -> None:
        values = {**DEFAULT_ANALYSIS_CONFIG, "unexpected": 1}
        with self.assertRaisesRegex(ValueError, "exactly"):
            validate_analysis_config(values)


if __name__ == "__main__":
    unittest.main()
