# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## read the data from cloud storage and display it

# COMMAND ----------

orders_path = 'dbfs:/mnt/globalmart/orders.csv'
orders_df = spark.read.option("header","true").option("inferSchema","true").csv(orders_path)

# COMMAND ----------

orders_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read each file and store in a seperate dataframe for to use it later

# COMMAND ----------

# Base folder path
base_path = "/mnt/globalmart/"

# Load each CSV into a separate DataFrame
addresses_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "addresses.csv")
customers_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "customers.csv")
orders_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "orders.csv")
order_items_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "orders_items.csv")
payment_methods_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "payment_methods.csv")
payments_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "payments.csv")
products_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "products.csv")
returns_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "returns.csv")
shipping_tier_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "shipping_tier.csv")
suppliers_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "suppliers.csv")

# Example: display orders
display(orders_df)


# COMMAND ----------

order_items_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Catalog and Database

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 2: Create catalog and database for Bronze Layer (do not have access for creating catalog)
# MAGIC -- CREATE CATALOG IF NOT EXISTS globalmart_catalog;
# MAGIC CREATE DATABASE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze Layer Delta Tables in catalog databases
# MAGIC ## 

# COMMAND ----------

# Step 3: Write to Bronze Layer Delta Tables
orders_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")
customers_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers")
products_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.products")
order_items_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.order_items")
payments_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.payments")


# COMMAND ----------

# MAGIC %md
# MAGIC **Display the data after writing to the Bronze Layer Delta tables, you can use Spark SQL to read from these tables and then show the data. Here’s how you do it in a Databricks notebook with PySpark:**

# COMMAND ----------

# Read the table into a DataFrame and display
orders_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")
customers_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers")
products_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.products")
order_items_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.order_items")
payments_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.payments")

# Display dataframes or show the first few rows

# display(orders_df)
# display(customers_df)
# display(products_df)
# display(order_items_df)
# display(payments_df)

# Alternatively, use show() to print a few rows in the notebook output
orders_df.show(5)
customers_df.show(5)
products_df.show(5)
order_items_df.show(5)
payments_df.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Simulate Incremental (Append) Load
# MAGIC ### 
# MAGIC This part mimics how new hourly data would be appended to your Bronze tables.

# COMMAND ----------

payment_methods_df.write.mode("overwrite").option("header", True).csv("dbfs:/mnt/globalmart/new_orders.csv")


# COMMAND ----------

# Step 4: Incremental Load Example (Append Mode)
new_orders_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load('dbfs:/mnt/globalmart/new_orders.csv')

# Append new data to existing table
orders_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_orders")

print("✅ Incremental load completed for 'orders' table.")


# COMMAND ----------

#  i have added the payment method dataframe in new_order_df for testing the incremental load.
orders_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **This code simply reads from the orders table and appends the data into the new_orders table, creating it if it does not already exist.**

# COMMAND ----------

# Read data from the existing orders table
new_orders_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")

# Write data to the new_orders table in append mode (will create if doesn't exist)
new_orders_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_orders")

print("✅ Data copied from 'orders' to 'new_orders' successfully.")


# COMMAND ----------

new_orders_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC **This will update your Delta table schema by removing those two columns safely.To delete the columns paymentmethod and methodname from the existing orders Delta table.**

# COMMAND ----------

# Read existing orders table
orders_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")

# Drop the two columns
orders_updated_df = orders_df.drop("PaymentMethodID", "MethodName")

# Overwrite the Delta table without those columns
orders_updated_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")

print("✅ Columns 'paymentmethod' and 'methodname' deleted from orders table.")


# COMMAND ----------

orders_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders")

orders_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Quality Checks (Simple 6 Dimensions)
# MAGIC ### 
# MAGIC This helps you identify raw data issues before transformation.

# COMMAND ----------

from pyspark.sql.functions import col, countDistinct, sum, when, isnan

# 1️⃣ Completeness
null_counts = customers_df.select([sum(col(c).isNull().cast("int")).alias(c) for c in customers_df.columns])
display(null_counts)

# 2️⃣ Uniqueness
unique_customers = customers_df.select(countDistinct("CustomerID")).collect()[0][0]
total_customers = customers_df.count()
print(f"🔹 Unique Customers: {unique_customers}/{total_customers}")

# 3️⃣ Validity
# Use a raw string for regex to prevent escape issues.
invalid_email = customers_df.filter(~col("Email").rlike(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")).count()
print(f"⚠️ Invalid Email Count: {invalid_email}")

# 4️⃣ Consistency
missing_orders = orders_df.filter(col("CustomerID").isNull()).count()
print(f"⚠️ Orders Missing Customer ID: {missing_orders}")

# 5️⃣ Accuracy (Example)
negative_price = products_df.filter(col("Actual_Price") < 0).count()
print(f"⚠️ Products with Negative Price: {negative_price}")

# 6️⃣ Timeliness
from pyspark.sql.functions import max as max_, min as min_
orders_df.select(min_("OrderDate"), max_("OrderDate")).show()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Track Incremental Changes (Bronze Versions)
# MAGIC ### 
# MAGIC You can view version history for Delta tables:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 6: View version history for Bronze table
# MAGIC DESCRIBE HISTORY thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **To see incremental records added in the latest version:**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders VERSION AS OF 0;
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.orders VERSION AS OF 1;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create and Insert Data into a Table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create a Customer Table
# MAGIC CREATE OR REPLACE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_customers (
# MAGIC     CustomerID STRING,
# MAGIC     FirstName STRING,
# MAGIC     LastName STRING,
# MAGIC     Email STRING,
# MAGIC     PhoneNumber STRING,
# MAGIC     DateOfBirth DATE,
# MAGIC     RegistrationDate DATE,
# MAGIC     PreferredPaymentMethodID STRING
# MAGIC );
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Insert Data (First Load)
# MAGIC INSERT INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_customers VALUES
# MAGIC ('CUST-15001', 'Vardaniya', 'Acharya', 'vardaniya.acharya274@icloud.com', '918319E11', '1993-12-19', '2012-02-05', 'PM-002'),
# MAGIC ('CUST-15002', 'Zaina', 'D’Alia', 'zaina282@yahoo.com', '919461E11', '1981-02-17', '2021-12-06', 'PM-002'),
# MAGIC ('CUST-15003', 'Zaina', 'Din', 'dinzaina590@gmail.com', '919334E11', '1995-11-03', '2014-12-11', 'PM-001');

# COMMAND ----------

new_customers_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_customers")

new_customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Overwrite Load Example (Simulating Incremental Load)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Overwrite the table (like second batch of data)
# MAGIC INSERT OVERWRITE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.new_customers VALUES
# MAGIC ('CUST-15010', 'Jiya', 'Srinivasan', 'jiya.srinivasan646@hotmail.com', '917103E11', '1994-09-13', '2018-12-19', 'PM-003'),
# MAGIC ('CUST-15011', 'Damini', 'Virk', 'damini.157@gmail.com', '918797E11', '1992-02-14', '2019-02-21', 'PM-002');
# MAGIC

# COMMAND ----------

new_customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### COPY INTO (Alternative Data Load to Bronze Layer)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create empty table before using COPY INTO
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into;
# MAGIC
# MAGIC -- Copy CSV data into Bronze table (fast method)
# MAGIC COPY INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into
# MAGIC FROM '/mnt/globalmart/customers.csv/'
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header'='true', 'inferSchema'='true')
# MAGIC COPY_OPTIONS ('mergeSchema'='true', 'emptySourceCheck.enabled'='false');
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Create Overwrite Test Table**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create a new overwrite test table
# MAGIC CREATE OR REPLACE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_overwrite_test (
# MAGIC     CustomerID STRING PRIMARY KEY,
# MAGIC     FirstName STRING,
# MAGIC     LastName STRING,
# MAGIC     Email STRING,
# MAGIC     PhoneNumber STRING,
# MAGIC     DateOfBirth DATE,
# MAGIC     RegistrationDate DATE,
# MAGIC     PreferredPaymentMethodID STRING
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### First Load (Insert Overwrite)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Insert initial data
# MAGIC INSERT OVERWRITE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_overwrite_test
# MAGIC VALUES 
# MAGIC ('CUST-15001', 'Vardaniya', 'Acharya', 'vardaniya.acharya274@icloud.com', '918319E11', '1993-12-19', '2012-02-05', 'PM-002'),
# MAGIC ('CUST-15002', 'Zaina', 'DAlia', 'zaina282@yahoo.com', '919461E11', '1981-02-17', '2021-12-06', 'PM-002'),
# MAGIC ('CUST-15003', 'Zaina', 'Din', 'dinzaina590@gmail.com', '919334E11', '1995-11-03', '2014-12-11', 'PM-001'),
# MAGIC ('CUST-15004', 'Amani', 'Bhattacharyya', 'amani.144@yahoo.com', '918052E11', '1991-10-22', '2017-07-20', 'PM-004');
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate First Load

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check data after first load
# MAGIC SELECT * 
# MAGIC FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_overwrite_test;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Second Load (Overwrite Existing Table)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Overwrite existing data with new batch
# MAGIC INSERT OVERWRITE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_overwrite_test
# MAGIC VALUES 
# MAGIC ('CUST-15012', 'Jiya', 'Srinivasan', 'jiya.srinivasan646@hotmail.com', '917103E11', '1994-09-13', '2018-12-19', 'PM-003'),
# MAGIC ('CUST-15013', 'Damini', 'Virk', 'damini.157@gmail.com', '918797E11', '1992-02-14', '2019-02-21', 'PM-002');
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify Second Load

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Confirm data replacement
# MAGIC SELECT * 
# MAGIC FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_overwrite_test;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### COPY INTO (for automatic ingestion)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Drop table if it exists
# MAGIC DROP TABLE IF EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customer_copy_into;
# MAGIC

# COMMAND ----------

# View files available in your bronze layer mount path
display(dbutils.fs.ls("/mnt/globalmart/"))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Copy Into Without Table Definition

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customer_copy_into_wto_schema (
# MAGIC     customer_id STRING,
# MAGIC     customer_name STRING,
# MAGIC     email STRING,
# MAGIC     phone STRING,
# MAGIC     created_date STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Creating empty Delta table beacause we are geeting error while creating table above.
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Copy Data Into Table

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into
# MAGIC FROM '/mnt/globalmart/customers.csv'
# MAGIC FILEFORMAT = CSV 
# MAGIC FORMAT_OPTIONS ('header'='true','inferSchema'='true','mergeSchema'='true','timestampFormat'='dd-MM-yyyy HH.mm')
# MAGIC COPY_OPTIONS ('mergeSchema'='true')
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Copy Result

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * 
# MAGIC FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.customers_copy_into;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Building Bronze Layer code for solving Questions.

# COMMAND ----------

# Step 1: Read CSV
addresses_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true") \
    .load("/mnt/globalmart/addresses.csv")

# Step 2: Rename invalid columns (remove spaces and special chars)
for col_name in addresses_df.columns:
    new_col = col_name.replace(" ", "_").replace("(", "").replace(")", "").replace("$", "")
    addresses_df = addresses_df.withColumnRenamed(col_name, new_col)

# Step 3: Write to Delta table
addresses_df.write.format("delta").mode("overwrite").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.addresses"
)


# COMMAND ----------

orders_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(base_path + "orders.csv")
display(orders_df)