import unittest
from types import SimpleNamespace
from unittest.mock import Mock, call

from pyspark.sql import SparkSession

from daily_report import build_fraud_reports, write_csv_safely


class DailyReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("daily-report-tests")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_fraud_rate_uses_valid_and_rejected_rows_and_groups_cards_by_user(self) -> None:
        columns = ["User", "Card", "Merchant_Name", "Merchant_City", "Hour"]
        transactions = self.spark.createDataFrame(
            [
                ("u1", "0", "M1", "C1", "10"),
                ("u1", "1", "M1", "C1", "10"),
                ("u2", "0", "M2", "C2", "11"),
            ],
            columns,
        )
        rejected = self.spark.createDataFrame(
            [
                ("u1", "0", "M1", "C1", "10", "FRAUD"),
                ("u1", "0", "M1", "C1", "10", "ERROR"),
                ("u2", "0", "M2", "C2", "11", "FRAUD"),
            ],
            columns + ["Reject_Reason"],
        )

        reports = build_fraud_reports(transactions, rejected)
        merchant_rows = {
            row["Merchant_Name"]: row.asDict()
            for row in reports["fraud_by_merchant"].collect()
        }
        card_rows = {
            (row["User"], row["Card"]): row.asDict()
            for row in reports["fraud_by_card"].collect()
        }

        self.assertEqual(4, merchant_rows["M1"]["Total_Transactions"])
        self.assertEqual(1, merchant_rows["M1"]["Fraud_Count"])
        self.assertEqual(0.25, merchant_rows["M1"]["Fraud_Rate"])
        self.assertEqual(3, card_rows[("u1", "0")]["Total_Transactions"])
        self.assertEqual(1, card_rows[("u1", "0")]["Fraud_Count"])
        self.assertEqual(2, card_rows[("u2", "0")]["Total_Transactions"])
        self.assertEqual(1, card_rows[("u2", "0")]["Fraud_Count"])

    def test_staged_report_write_failure_keeps_existing_report(self) -> None:
        fs = Mock()
        fs.mkdirs.return_value = True
        fs.exists.side_effect = lambda path: path is staging
        fs.delete.return_value = True
        fs.rename.return_value = True

        parent, target, staging, backup = Mock(), Mock(), Mock(), Mock()
        target.getParent.return_value = parent
        target.getFileSystem.return_value = fs
        target.getName.return_value = "merchant_daily"
        staging.toString.return_value = "/reports/_merchant_daily_staging"
        path_factory = Mock(side_effect=[target, staging, backup])

        spark = SimpleNamespace(
            _jvm=SimpleNamespace(
                org=SimpleNamespace(
                    apache=SimpleNamespace(
                        hadoop=SimpleNamespace(fs=SimpleNamespace(Path=path_factory)),
                    ),
                ),
            ),
            _jsc=SimpleNamespace(hadoopConfiguration=Mock(return_value="hadoop-conf")),
        )
        dataframe = Mock()
        writer = dataframe.coalesce.return_value.write
        writer.mode.return_value = writer
        writer.options.return_value = writer
        writer.csv.side_effect = OSError("simulated staging failure")

        with self.assertRaisesRegex(OSError, "simulated staging failure"):
            write_csv_safely(spark, dataframe, "/reports/merchant_daily")

        fs.rename.assert_not_called()
        fs.delete.assert_called_once_with(staging, True)

    def test_staged_report_replacement_renames_new_data_and_removes_backup(self) -> None:
        fs = Mock()
        fs.mkdirs.return_value = True
        fs.exists.side_effect = lambda path: path is target
        fs.rename.return_value = True
        fs.delete.return_value = True

        parent, target, staging, backup = Mock(), Mock(), Mock(), Mock()
        target.getParent.return_value = parent
        target.getFileSystem.return_value = fs
        target.getName.return_value = "merchant_daily"
        staging.toString.return_value = "/reports/_merchant_daily_staging"
        path_factory = Mock(side_effect=[target, staging, backup])
        spark = SimpleNamespace(
            _jvm=SimpleNamespace(
                org=SimpleNamespace(
                    apache=SimpleNamespace(
                        hadoop=SimpleNamespace(fs=SimpleNamespace(Path=path_factory)),
                    ),
                ),
            ),
            _jsc=SimpleNamespace(hadoopConfiguration=Mock(return_value="hadoop-conf")),
        )
        dataframe = Mock()
        writer = dataframe.coalesce.return_value.write
        writer.mode.return_value = writer
        writer.options.return_value = writer

        write_csv_safely(spark, dataframe, "/reports/merchant_daily")

        self.assertEqual([call(target, backup), call(staging, target)], fs.rename.call_args_list)
        fs.delete.assert_called_once_with(backup, True)

    def test_staged_report_publish_failure_restores_previous_data(self) -> None:
        fs = Mock()
        fs.mkdirs.return_value = True
        fs.exists.side_effect = [True, True, False, True]
        fs.rename.side_effect = [True, False, True]
        fs.delete.return_value = True

        parent, target, staging, backup = Mock(), Mock(), Mock(), Mock()
        target.getParent.return_value = parent
        target.getFileSystem.return_value = fs
        target.getName.return_value = "merchant_daily"
        staging.toString.return_value = "/reports/_merchant_daily_staging"
        path_factory = Mock(side_effect=[target, staging, backup])
        spark = SimpleNamespace(
            _jvm=SimpleNamespace(
                org=SimpleNamespace(
                    apache=SimpleNamespace(
                        hadoop=SimpleNamespace(fs=SimpleNamespace(Path=path_factory)),
                    ),
                ),
            ),
            _jsc=SimpleNamespace(hadoopConfiguration=Mock(return_value="hadoop-conf")),
        )
        dataframe = Mock()
        writer = dataframe.coalesce.return_value.write
        writer.mode.return_value = writer
        writer.options.return_value = writer

        with self.assertRaisesRegex(OSError, "Could not publish staged report"):
            write_csv_safely(spark, dataframe, "/reports/merchant_daily")

        self.assertEqual(
            [call(target, backup), call(staging, target), call(backup, target)],
            fs.rename.call_args_list,
        )


if __name__ == "__main__":
    unittest.main()
