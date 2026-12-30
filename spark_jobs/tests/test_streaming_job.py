import unittest
from datetime import datetime

from pyspark.sql import SparkSession, types as T

from streaming_job import SCHEMA, split_batch, transform


class StreamingJobTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("streaming-job-tests")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.parsed_schema = T.StructType([
            T.StructField("kafka_ts", T.TimestampType()),
            T.StructField("raw_value", T.StringType()),
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            *SCHEMA.fields,
        ])

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def make_parsed_row(self, amount: str, fraud: str = "No", error: str = ""):
        return (
            datetime(2020, 1, 2, 10, 0),
            '{"Amount":"' + amount + '"}',
            "credit-card-transactions",
            0,
            1,
            "0",
            "0",
            "2020",
            "1",
            "2",
            "10:00",
            amount,
            "Chip",
            "1234567890123456789",
            "City",
            "State",
            "12345",
            "5411",
            error,
            fraud,
            "txn-1",
        )

    def test_negative_amount_is_a_valid_return(self) -> None:
        parsed = self.spark.createDataFrame(
            [self.make_parsed_row("-10.00")],
            self.parsed_schema,
        )

        valid, rejected = split_batch(
            transform(parsed),
            (25000.0, "2026-12-30", "test"),
        )

        self.assertEqual(0, rejected.count())
        row = valid.select("Transaction_Type", "Amount_USD", "Amount_VND").first()
        self.assertEqual("RETURN", row["Transaction_Type"])
        self.assertEqual(-10.0, float(row["Amount_USD"]))
        self.assertEqual(-250000.0, float(row["Amount_VND"]))

    def test_fraud_takes_precedence_when_a_row_also_has_an_error(self) -> None:
        parsed = self.spark.createDataFrame(
            [self.make_parsed_row("10.00", fraud="Yes", error="Bad PIN")],
            self.parsed_schema,
        )

        valid, rejected = split_batch(
            transform(parsed),
            (25000.0, "2026-12-30", "test"),
        )

        self.assertEqual(0, valid.count())
        self.assertEqual("FRAUD", rejected.select("Reject_Reason").first()["Reject_Reason"])


if __name__ == "__main__":
    unittest.main()
