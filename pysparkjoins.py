from pyspark.sql import SparkSession
from pyspark.sql.functions import expr

from lib.logger import Log4J

if __name__ =="__main__":
    spark = SparkSession \
            .builder \
            .master("local[3]") \
            .appName("pysparkjoins") \
            .getOrCreate()
    logger = Log4J(spark)
    emp = [(1, "Smith", -1, "2018", "10", "M", 3000),
           (2, "Rose", 1, "2010", "20", "M", 4000),
           (3, "Williams", 1, "2010", "10", "M", 1000),
           (4, "Jones", 2, "2005", "10", "F", 2000),
           (5, "Brown", 2, "2010", "40", "", -1),
           (6, "Brown", 2, "2010", "50", "", -1)
           ]
    empColumns = ["emp_id", "name", "superior_emp_id", "year_joined",
                  "emp_dept_id", "gender", "salary"]
    empDF = spark.createDataFrame(emp,empColumns)
    empDF.printSchema()
    empDF.show()

    dept = [("Finance", 10),
            ("Marketing", 20),
            ("Sales", 30),
            ("IT", 40)
            ]
    deptColumns = ["dept_name", "dept_id"]
    deptDF = spark.createDataFrame(dept,deptColumns)
    deptDF.printSchema()
    deptDF.show()
    logger.info("Spark Inner Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"inner") \
            .show()
    logger.info("Spark Left Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"left") \
            .show()
    logger.info("Spark Right Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"right") \
            .show()
    logger.info("Spark Full Outer Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"outer") \
            .show()
    logger.info("Spark Leftsemi Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"leftsemi") \
            .show()
    logger.info("Spark Leftanti Join")
    empDF.join(deptDF,empDF.emp_dept_id == deptDF.dept_id,"leftanti") \
            .show()