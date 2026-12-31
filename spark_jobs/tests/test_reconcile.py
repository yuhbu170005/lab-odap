import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from unittest.mock import patch

from pyspark.sql import SparkSession

from common import CSV_OPTIONS
from reconcile import parse_target_offsets, reconcile_offsets
from streaming_job import BRONZE_SCHEMA


class ReconcileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("reconcile-tests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.ansi.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "4")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_target_offsets_are_validated_and_normalized(self) -> None:
        self.assertEqual({0: 12, 1: 0}, parse_target_offsets('{"0": 12, "1": 0}'))
        with self.assertRaisesRegex(ValueError, "exclusive end offset"):
            parse_target_offsets('{"0": -1}')
        with self.assertRaisesRegex(ValueError, "JSON object"):
            parse_target_offsets("[]")

    def test_reconciles_duplicate_and_invalid_amount_rows_at_fixed_offsets(self) -> None:
        directory = tempfile.mkdtemp(prefix="reconcile-test-")
        bronze_path = os.path.join(directory, "bronze")
        transactions_path = os.path.join(directory, "transactions")
        rejected_path = os.path.join(directory, "rejected")

        def raw_record(transaction_id: str, amount: str, fraud: str = "No") -> str:
            return json.dumps({
                "User": "0",
                "Card": "0",
                "Year": "2020",
                "Month": "1",
                "Day": "2",
                "Time": "10:00",
                "Amount": amount,
                "Use Chip": "Chip",
                "Merchant Name": "Merchant",
                "Merchant City": "City",
                "Merchant State": "State",
                "Zip": "12345",
                "MCC": "5411",
                "Errors?": "",
                "Is Fraud?": fraud,
                "transaction_id": transaction_id,
            })

        try:
            bronze_rows = [
                (raw_record("id-1", "10.00"), "credit-card-transactions", 0, 0,
                 datetime(2026, 12, 31, 10, 0)),
                (raw_record("id-1", "10.00"), "credit-card-transactions", 0, 1,
                 datetime(2026, 12, 31, 10, 0)),
                (raw_record("id-2", "-5.00", "Yes"), "credit-card-transactions", 0, 2,
                 datetime(2026, 12, 31, 10, 0)),
                (raw_record("id-3", "$12abc"), "credit-card-transactions", 0, 3,
                 datetime(2026, 12, 31, 10, 0)),
                (raw_record("id-after-target", "99.00"), "credit-card-transactions", 0, 4,
                 datetime(2026, 12, 31, 10, 0)),
            ]
            (self.spark.createDataFrame(bronze_rows, BRONZE_SCHEMA)
             .write.mode("overwrite").parquet(bronze_path))

            transaction_schema = "transaction_id STRING, Amount_USD STRING"
            (self.spark.createDataFrame([("id-1", "10.00")], transaction_schema)
             .write.mode("overwrite").options(**CSV_OPTIONS)
             .csv(os.path.join(transactions_path, "process_date=2026-12-31")))
            (self.spark.createDataFrame(
                [("id-2", "-5.00"), ("id-3", "")],
                transaction_schema,
            ).write.mode("overwrite").options(**CSV_OPTIONS)
             .csv(os.path.join(rejected_path, "process_date=2026-12-31")))

            with (
                patch("reconcile.BRONZE_PATH", bronze_path),
                patch("reconcile.TRANSACTIONS_PATH", transactions_path),
                patch("reconcile.REJECTED_PATH", rejected_path),
            ):
                report = reconcile_offsets(
                    self.spark,
                    "credit-card-transactions",
                    {0: 4},
                )

            self.assertEqual(4, report["bronze_rows"])
            self.assertEqual(3, report["bronze_unique_ids"])
            self.assertEqual(1, report["duplicate_input_rows"])
            self.assertEqual(3, report["silver_rows"])
            self.assertEqual(1, report["bronze_invalid_amounts"])
            self.assertEqual(Decimal("5.00"), report["bronze_amount_sum"])
            self.assertEqual(report["bronze_amount_sum"], report["silver_amount_sum"])
        finally:
            shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
