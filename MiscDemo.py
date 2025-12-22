from pyspark.sql import SparkSession
from pyspark.sql.functions import monotonically_increasing_id, expr, col, when, to_date
from pyspark.sql.types import IntegerType

if __name__ =="__main__":
    spark = SparkSession.builder \
            .master("local[3]") \
            .appName("MiscDemo") \
            .getOrCreate()

    data_list = [("Ravi","28","1","2002"),
                 ("Abdul","23","5","81"),
                 ("John","12","12","6"),
                 ("Rosy","7","8","63"),
                 ("Abdul","23","5","81")]

    raw_df = spark.createDataFrame(data_list).toDF("name","day","month","year").repartition(3)
    raw_df.printSchema()
    raw_df.show(5)
    df1 = raw_df.withColumn("id",monotonically_increasing_id())
    df1.show(5)
    df2 = df1.withColumn("year",expr("""
                        case when year < 21 then cast(year as int) + 2000
                        when year <100 then cast(year as int) + 1900
                        else cast(year as int) 
                        end
                        """))
    df2.show(5)
    df3 = df1.withColumn("year", expr("""
                            case when year < 21 then year + 2000
                            when year <100 then year + 1900
                            else year 
                            end
                            """).cast(IntegerType()))
    df3.printSchema()
    df3.show(5)

    df4 = df1.withColumn("day",col("day").cast(IntegerType())) \
                .withColumn("month",col("month").cast(IntegerType())) \
                .withColumn("year",col("year").cast(IntegerType()))

    df5 = df4.withColumn("year", expr("""
                                case when year < 21 then year + 2000
                                when year <100 then year + 1900
                                else year 
                                end
                                """))
    df5.show(5)

    df6 = df4.withColumn("year", when(col("year") <21, col("year")+2000) \
                                        .when(col("year") <100, col("year")+1900) \
                                        .otherwise(col("year")))
    df6.show()

    df7 = df6.withColumn("DOB",expr("to_date(concat(day,'/',month,'/',year),'d/M/y')"))
    df7.show()

    df8 = df6.withColumn("DOB" ,to_date(expr("concat(day,'/',month,'/',year)"),'d/M/y')) \
                .drop('day','month','year') \
                .dropDuplicates(['name','DOB']) \
                .sort(expr('dob desc'))
    df8.show()