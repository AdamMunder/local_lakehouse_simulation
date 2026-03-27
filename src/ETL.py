
from pyspark.sql import functions as F

def run_etl(spark):
 print(" STEP ONE: use spark turn csv files into parquet files and dump them in lake house bronze layer")
    # 2. Define your exact file paths
 orders_csv = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\data_lake\orders.csv"
 orders_destination_bronze = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\bronze\orders"

 customers_csv = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\data_lake\customers.csv"
 customers_destination_bronze = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\bronze\customers"

 products_csv = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\data_lake\products.csv"
 products_destination_bronze = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\bronze\products"

 # 3. Read the Raw CSV
 df_orders = spark.read.csv(orders_csv, header=True, inferSchema=True)
 df_customers = spark.read.csv(customers_csv, header=True, inferSchema=True)
 df_products = spark.read.csv(products_csv, header=True, inferSchema=True)

 # 4. Save it as Parquet into the Bronze folder
 df_orders.write.mode("overwrite").parquet(orders_destination_bronze)
 df_customers.write.mode("overwrite").parquet(customers_destination_bronze)
 df_products.write.mode("overwrite").parquet(products_destination_bronze)

 print("Orders, Customers, and Products successfully saved to Bronze as Parquet!,STEP 1 done successfully")
 print("STEP 2: making Spark read the parquet files into a spark df,then preforming some changes and joining Orders&Customers into gold layer table")

 # 1. Read the Parquet into spark data frame (parquet we saved in the bronze layer not the csv!)
 df_orders_parquet = spark.read.parquet(orders_destination_bronze)
 df_customers_parquet = spark.read.parquet(customers_destination_bronze)

 # 2. preform transformation (here I have changed first and last name in customers table to all capital letters, example: Adam->ADAM.)
 df_all_upper_case = df_customers_parquet.withColumns({"first_name" : F.upper("first_name"),"last_name" :F.upper("last_name")})

 # 3. preform inner join customers(all_upper_case) with orders on customer_id (foreign key) to form big truth table for BI reports
 df_big_table = df_orders_parquet.join(df_all_upper_case, "customer_id", "inner")

# 4. save the ready&clean "one_big_table" in the silver layer as a parquet file
 silver_layer_path = r"C:\Users\ASUS\PycharmProjects\local_lakehouse_simulation\lake_house\silver\one_big_table"
 df_big_table.write.mode("overwrite").parquet(silver_layer_path)
 print("STEP 2 Finished: One Big Table is now sitting in the Silver Layer!")
