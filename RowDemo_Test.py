from datetime import date
from unittest import TestCase

from pyspark.sql.session import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, Row

from RowDemo import to_date_df


class RowDemoTestCase(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession \
                    .builder \
                    .master("local[3]") \
                    .appName("RowDemo_Test") \
                    .getOrCreate()

        my_schema = StructType([
            StructField("ID", StringType()),
            StructField("EventDate",StringType())
        ])

        my_rows = [Row("123","4/5/2020") ,Row("124","4/5/2020"), Row("125","4/5/2020"), Row("126","4/5/2020")]
        my_rdd = cls.spark.sparkContext.parallelize(my_rows, 2)
        cls.my_df = cls.spark.createDataFrame(my_rdd,my_schema)


    def test_data_type(self):
        rows = to_date_df(self.my_df,"M/d/y", "EventDate").collect()
        for row in rows:
            self.assertIsInstance(row["EventDate"], date)

    def test_date_value(self):
        rows = to_date_df(self.my_df, "M/d/y", "EventDate").collect()
        for row in rows:
            self.assertEqual(row["EventDate"],date(2020, 4,5 ))
