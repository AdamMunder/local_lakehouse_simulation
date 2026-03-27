
def run_analytics(spark):
 print("STEP 3: loading the silver layer table and creating a BI report&Saving it to gold layer")
 #load big table from silver layer to create BI report from it
 one_big_table_path =  r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\silver\one_big_table"
 df_one_big_table = spark.read.parquet(one_big_table_path)
 #create a query that shows the top 5 costumers who ordered the most
 df_one_big_table.createOrReplaceTempView("one_big_table")
 BI_Report = spark.sql("""
 SELECT customer_id,first_name,last_name,country,COUNT(*) AS number_of_orders
 FROM one_big_table
 GROUP BY customer_id,first_name,last_name,country
 ORDER BY number_of_orders DESC 
 LIMIT 5;
 """)
 gold_path = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\gold\BI_report"
 BI_Report.write.mode("overwrite").parquet(gold_path)
 BI_Report.show()
 print("STEP 3 done successfully")