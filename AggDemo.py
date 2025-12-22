from pyspark.sql.functions import weekofyear, to_date
from pyspark.sql.session import SparkSession
import pyspark.sql.functions as f

from lib.logger import Log4J

if __name__ == "__main__":
    spark = SparkSession \
            .builder \
            .appName("AggDemo") \
            .master("local[3]") \
            .getOrCreate()
    logger = Log4J(spark)
    invoice_df = spark.read \
                .format("csv") \
                .option("inferSchema", "true") \
                .option("header","true") \
                .load("data/invoices.csv")

    invoice_df.select(f.count("*").alias("count *"),
                      f.sum("quantity").alias("Total quantity"),
                      f.avg("UnitPrice").alias("AvgPrice"),
                      f.countDistinct("InvoiceNo").alias("CountDistinct")).show()

    invoice_df.selectExpr(
        "count(1) as `count 1`",
        "count(StockCode) as `count field`",
        "sum(Quantity) as TotalQuantity",
        "avg(UnitPrice) as AvgPrice"
    ).show()

    invoice_df.createOrReplaceTempView("sales")
    spark.sql("""
    select Country, Invoiceno, sum(Quantity) as TotalQuantity,
    round(sum(Quantity*UnitPrice),2) as InvoiceValue from sales GROUP BY Country, InvoiceNo""").show()

    summary_df = invoice_df \
                .groupBy("Country", "InvoiceNo") \
                .agg(f.sum("Quantity").alias("TotalQuantity"),
                f.round(f.sum(f.expr("Quantity * UnitPrice")),2).alias("Invoicevalue"),
                     f.expr("round(sum(Quantity * UnitPrice), 2) as InvoiceValueExpr"))

    summary_df.show()

    invoice_df_new = invoice_df.where("year(to_date(InvoiceDate,'dd-MM-yyyy H.mm')) == 2010").withColumn("weeknumber", weekofyear(to_date("InvoiceDate",'dd-MM-yyyy H.mm'))) \

    invoice_df_new.show(5)
    aggr_df = invoice_df_new \
                .groupBy("Country","weeknumber") \
                .agg(f.countDistinct("InvoiceNo").alias("Numinvoices"),
                     f.sum("Quantity").alias("TotalQuantity"),
                     f.round(f.sum(f.expr("Quantity * UnitPrice")),2).alias("InvoiceValue")) \
                .sort("Country","weeknumber")

    aggr_df.coalesce(1) \
        .write \
        .format("parquet") \
            .mode("overwrite") \
            .save("data/output")
