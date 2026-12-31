import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from common import CSV_OPTIONS, read_csv


class CommonCsvReaderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("common-csv-reader-tests")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_reads_legacy_flat_and_new_partitioned_files_together(self) -> None:
        with tempfile.TemporaryDirectory(prefix="mixed-silver-csv-") as directory:
            root = Path(directory)
            (self.spark.createDataFrame([("legacy-id", "1.00")], ["transaction_id", "Amount_USD"])
             .write.mode("overwrite").options(**CSV_OPTIONS).csv(str(root)))
            partition = root / "process_date=2026-12-30"
            (self.spark.createDataFrame([("partition-id", "2.00")], ["transaction_id", "Amount_USD"])
             .write.mode("overwrite").options(**CSV_OPTIONS).csv(str(partition)))

            result = read_csv(self.spark, str(root))
            rows = {row["transaction_id"]: row["Amount_USD"] for row in result.collect()}

            self.assertEqual(
                {"legacy-id": "1.00", "partition-id": "2.00"},
                rows,
            )
            self.assertEqual(["transaction_id", "Amount_USD"], result.columns)


if __name__ == "__main__":
    unittest.main()
