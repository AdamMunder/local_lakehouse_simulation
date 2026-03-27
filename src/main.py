from pyspark.sql import SparkSession
from Analytics import run_analytics
from ETL import run_etl

if __name__ == "__main__":
    # 1. start one spark session and pass it to two methods ETL&analytics...more efficient
    spark = SparkSession.builder \
        .appName("Spark_Pipeline") \
        .master("local[*]") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    print("Starting full Lakehouse Pipeline...")

    # 2. run the ETL (bronze and silver layers)
    run_etl(spark)

    # 3. run the BI on the big table created and load it to gold layer + show results
    run_analytics(spark)

    print("Pipeline finished successfully. Closing Spark session.")
    spark.stop()

