import shutil
import tempfile
import unittest
from datetime import date

from pyspark.sql import SparkSession

from common import CSV_OPTIONS, read_csv
from compact_silver import compact_partition, is_completed_process_date


class CompactSilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("compact-silver-tests")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_only_valid_earlier_process_date_partitions_are_selected(self) -> None:
        today = date(2026, 12, 31)
        self.assertTrue(is_completed_process_date("process_date=2026-12-30", today))
        self.assertFalse(is_completed_process_date("process_date=2026-12-31", today))
        self.assertFalse(is_completed_process_date("process_date=bad-date", today))
        self.assertFalse(is_completed_process_date("_compact_tmp_2026-12-30", today))

    def test_compaction_preserves_rows_and_transaction_ids(self) -> None:
        directory = tempfile.mkdtemp(prefix="compact-silver-test-")
        partition_path = f"{directory}/process_date=2026-12-30"
        try:
            data = self.spark.createDataFrame(
                [(f"id-{index}", str(index)) for index in range(4)],
                ["transaction_id", "Amount_USD"],
            ).repartition(2)
            data.write.mode("overwrite").options(**CSV_OPTIONS).csv(partition_path)

            self.assertTrue(compact_partition(self.spark, partition_path))
            compacted_files = [
                status.getPath().getName()
                for status in self.spark._jvm.org.apache.hadoop.fs.Path(partition_path)
                .getFileSystem(self.spark._jsc.hadoopConfiguration())
                .listStatus(self.spark._jvm.org.apache.hadoop.fs.Path(partition_path))
                if status.isFile() and status.getPath().getName().startswith("part-")
            ]
            result = read_csv(self.spark, partition_path)
            self.assertEqual(1, len(compacted_files))
            self.assertEqual(["transaction_id", "Amount_USD"], result.columns)
            self.assertEqual(4, result.count())
            self.assertEqual(4, result.select("transaction_id").distinct().count())
        finally:
            shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
