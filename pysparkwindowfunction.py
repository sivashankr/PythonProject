from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F


if __name__ =='__main__':
    spark = SparkSession.builder \
            .master("local[3]") \
            .appName("pysparkwindowfunction") \
            .getOrCreate()

    data = [("Bob","HR",1200),("Frank","HR",1100),("Alice","HR",1000),
            ("David","IT",1700),("Eve","IT",1600),("Cathy","IT",1500)]
    columns = ["Name","Department","Salary"]

    df = spark.createDataFrame(data,columns)
    df.show()

    window_spec = Window.partitionBy("Department").orderBy(F.column("Salary").desc())

    df_results = df.withColumn("rank",F.rank().over(window_spec)) \
                    .withColumn("row_number",F.row_number().over(window_spec)) \
                    .withColumn("running_total_salary",F.sum("Salary").over(window_spec))
    df_results.show()