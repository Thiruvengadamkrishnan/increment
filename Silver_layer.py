# Databricks notebook source
# Import all built-in PySpark SQL functions (like col, sum, count, etc.)
from pyspark.sql.functions import *

# Import all data type definitions (like StringType, IntegerType, etc.)
from pyspark.sql.types import *


# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze Layer Tables
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC The Bronze layer typically contains raw ingested data.
# MAGIC Here, we are fetching all tables from the amazon.bronze_ecom schema and loading each one into a corresponding PySpark DataFrame.

# COMMAND ----------

# Fetch list of tables
tables_df = spark.sql("SHOW TABLES IN thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db")

# Display for verification
display(tables_df)

# Loop and create DataFrames, skipping system tables (names starting with '_')
for row in tables_df.collect():
    table_name = row['tableName'] if 'tableName' in row.asDict() else row['name']
    
    # Skip system / hidden tables
    if table_name.startswith("_"):
        continue
    
    df_name = f"{table_name}_df"
    
    # Safely create DataFrame
    try:
        globals()[df_name] = spark.table(f"thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.bronze_layer_db.{table_name}")
        print(f"Loaded: {df_name}")
    except Exception as e:
        print(f"Skipping {table_name}: {e}")


# COMMAND ----------

# MAGIC %md
# MAGIC Create Silver Schema
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC We create a new schema (thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db) that will store refined, cleaned, and quality-checked data.
# MAGIC This marks the transition from raw (bronze) → clean (silver).

# COMMAND ----------

# MAGIC %sql
# MAGIC create database if not exists thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Customers Table Processing
# MAGIC
# MAGIC 🧾 Data Quality Checks
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC This section performs essential data quality checks on the customers_df DataFrame — verifying missing values, duplicates, and statistical summaries before promoting to Silver layer.

# COMMAND ----------

from pyspark.sql.functions import col, sum

# ✅ Check for Missing Values
# For each column, count how many null (missing) values exist
missing_values = customers_df.select([
    sum(col(c).isNull().cast("int")).alias(c) for c in customers_df.columns
])
display(missing_values)


# COMMAND ----------

# ✅ Check for Duplicate Rows (full row duplicates)
duplicate_count = (
    customers_df.groupBy(customers_df.columns)  # Group by all columns
    .count()                                    # Count occurrences
    .filter("count > 1")                        # Filter where count > 1 (duplicates)
    .count()                                    # Count total duplicate rows
)
print(f"Number of duplicate rows: {duplicate_count}")


# COMMAND ----------

# ✅ Generate Summary Statistics (mean, stddev, min, max for numeric columns)
summary_stats = customers_df.describe()
display(summary_stats)


# COMMAND ----------

# ✅ Check for Duplicates in 'CustomerID' column
# Group by CustomerID and find if any appear more than once
duplicates = customers_df.groupBy("CustomerID").count().filter("count > 1")

# Display duplicate CustomerIDs if any
display(duplicates)

# Count the number of duplicate CustomerIDs
duplicate_count = duplicates.count()
print(f"Number of duplicate customer_ids: {duplicate_count}")


# COMMAND ----------

# MAGIC %md
# MAGIC Optional Step: Drop Duplicates (if necessary)
# MAGIC
# MAGIC (You can include this extra cell to clean data before saving.)

# COMMAND ----------

# Drop duplicate CustomerIDs to ensure data integrity
customers_df = customers_df.dropDuplicates(["CustomerID"])


# COMMAND ----------

# MAGIC %md
# MAGIC ### Create and Load Customers Table (Silver Layer)
# MAGIC ### 
# MAGIC Markdown Explanation:
# MAGIC
# MAGIC Now that data quality checks are complete, we create a structured Delta table in the Silver schema.
# MAGIC Delta format enables ACID transactions, schema enforcement, and time travel — ideal for analytics.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers (
# MAGIC     CustomerID VARCHAR(50) PRIMARY KEY,
# MAGIC     FirstName VARCHAR(100),
# MAGIC     LastName VARCHAR(100),
# MAGIC     Email VARCHAR(255) NOT NULL,
# MAGIC     PhoneNumber BIGINT,
# MAGIC     DateOfBirth DATE,
# MAGIC     RegistrationDate DATE,
# MAGIC     PreferredPaymentMethodID VARCHAR(50)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# Append the cleaned and verified customers data into the Silver table
customers_df.write.mode("append").option("mergeSchema", "true").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Suppliers and Shipping Tier Tables
# MAGIC ### 
# MAGIC 🧩 Create Silver Tables
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC
# MAGIC We define two additional Silver layer tables — suppliers and shipping_tier — with primary identifiers and structured columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create Suppliers Table
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.suppliers (
# MAGIC     SupplierID VARCHAR(50) PRIMARY KEY,
# MAGIC     SupplierName VARCHAR(255),
# MAGIC     SupplierEmail VARCHAR(255),
# MAGIC     City VARCHAR(50)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- Create Shipping Tier Table
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier (
# MAGIC     ShippingTierID VARCHAR(50) PRIMARY KEY,
# MAGIC     TierName VARCHAR(255),
# MAGIC     Cost_Rs INT
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Load Data into Silver Tables
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC Finally, we append clean and validated data from Bronze → Silver layer for suppliers and shipping_tier.

# COMMAND ----------

# Append supplier data to the Silver suppliers table

# Example: reading supplier data into a DataFrame
suppliers_df = spark.read.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.suppliers")

# Example: reading shipping tier data into a DataFrame
shipping_tier_df = spark.read.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier")


suppliers_df.write.mode("append").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.suppliers")

# Append shipping tier data to the Silver shipping_tier table
shipping_tier_df.write.mode("append").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier")


# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Extra Optional Verification Cell

# COMMAND ----------

# Verify data was successfully written to Silver tables
display(spark.sql("SELECT COUNT(*) AS total_customers FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers"))
display(spark.sql("SELECT COUNT(*) AS total_suppliers FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.suppliers"))
display(spark.sql("SELECT COUNT(*) AS total_tiers FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier"))


# COMMAND ----------

# MAGIC %md
# MAGIC 🪶 Orders Table Processing
# MAGIC 🧾 Data Quality and Integrity Checks
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC Before promoting orders_df from the Bronze to the Silver layer, we perform multiple data quality checks:
# MAGIC
# MAGIC Detect missing or null values
# MAGIC
# MAGIC Identify duplicate rows
# MAGIC
# MAGIC Validate referential integrity (ensuring all CustomerIDs exist in the Customers table)
# MAGIC
# MAGIC Summarize key numeric data for insights

# COMMAND ----------

# Import necessary PySpark functions
from pyspark.sql.functions import col, sum

# ✅ Check for Missing Values in Each Column
# For each column, count how many null values exist
missing_values = orders_df.select([
    sum(col(c).isNull().cast("int")).alias(c) for c in orders_df.columns
])
display(missing_values)


# COMMAND ----------

# ✅ Check for Duplicate Rows
# Group by all columns and count occurrences; filter where count > 1
duplicate_count = (
    orders_df.groupBy(orders_df.columns)
    .count()
    .filter("count > 1")
    .count()
)
print(f"Number of duplicate rows: {duplicate_count}")


# COMMAND ----------

# ✅ View Summary Statistics (mean, min, max for numeric columns)
summary_stats = orders_df.describe()
display(summary_stats)


# COMMAND ----------

# ✅ Check for Duplicate OrderIDs (primary key should be unique)
duplicates = orders_df.groupBy("OrderID").count().filter("count > 1")

# Display duplicate OrderIDs if any
display(duplicates)

# Count total duplicate OrderIDs
duplicate_count = duplicates.count()
print(f"Number of duplicate OrderIDs: {duplicate_count}")


# COMMAND ----------

# MAGIC %md
# MAGIC ⚙️ Referential Integrity Check
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC We ensure data consistency between orders_df and customers_df.
# MAGIC If any CustomerID in Orders doesn’t exist in Customers, it indicates a referential integrity issue.

# COMMAND ----------

# ✅ Find CustomerIDs in Orders that are NOT in Customers table
non_matching_customer_ids = orders_df.join(
    customers_df, orders_df.CustomerID == customers_df.CustomerID, "left_anti"
)

# Display orders with invalid CustomerIDs
display(non_matching_customer_ids)


# COMMAND ----------

# MAGIC %md
# MAGIC 🧹 Optional Cleanup (Recommended Before Load)

# COMMAND ----------

# Drop duplicate OrderIDs if any are found (keep the first occurrence)
orders_df = orders_df.dropDuplicates(["OrderID"])

# Optionally, filter out orders with invalid CustomerIDs (ensures foreign key validity)
orders_df = orders_df.join(customers_df, "CustomerID", "inner")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Create and Load Orders Table (Silver Layer)
# MAGIC ### 
# MAGIC Markdown Explanation:
# MAGIC We now define the orders Delta table under the Silver schema.
# MAGIC This table maintains foreign key relationships to the customers, suppliers, and shipping_tier tables.__

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders (
# MAGIC     OrderID VARCHAR(50) PRIMARY KEY,
# MAGIC     CustomerID VARCHAR(50),
# MAGIC     OrderDate TIMESTAMP NOT NULL,
# MAGIC     ShippingDate TIMESTAMP,
# MAGIC     ExpectedDeliveryDate TIMESTAMP,
# MAGIC     ActualDeliveryDate TIMESTAMP,
# MAGIC     ShippingTierID VARCHAR(50),
# MAGIC     SupplierID VARCHAR(50),
# MAGIC     FOREIGN KEY (CustomerID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers(CustomerID),
# MAGIC     FOREIGN KEY (SupplierID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.suppliers(SupplierID),
# MAGIC     FOREIGN KEY (ShippingTierID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier(ShippingTierID)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 🔄 Data Type Transformation and Loading

# COMMAND ----------

from pyspark.sql.types import TimestampType

# ✅ Convert date-like columns to TimestampType for consistent querying
orders_df = orders_df.withColumn("OrderDate", orders_df["OrderDate"].cast(TimestampType()))
orders_df = orders_df.withColumn("ShippingDate", orders_df["ShippingDate"].cast(TimestampType()))
orders_df = orders_df.withColumn("ExpectedDeliveryDate", orders_df["ExpectedDeliveryDate"].cast(TimestampType()))
orders_df = orders_df.withColumn("ActualDeliveryDate", orders_df["ActualDeliveryDate"].cast(TimestampType()))


# COMMAND ----------

# ✅ Load Cleaned Orders Data into Silver Layer
orders_df.write.mode("append").option("mergeSchema", "true").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 🔍 Verification

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_orders FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📦 Products Table Processing ## 
# MAGIC
# MAGIC 🧾 Data Quality Checks
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC We now perform data quality validation for the products_df DataFrame.
# MAGIC The checks include:
# MAGIC
# MAGIC Missing values
# MAGIC
# MAGIC Duplicate records
# MAGIC
# MAGIC Summary statistics
# MAGIC
# MAGIC Data type inspection

# COMMAND ----------

from pyspark.sql.functions import col, sum

# ✅ Check for Missing Values in each column
missing_values = products_df.select([
    sum(col(c).isNull().cast("int")).alias(c) for c in products_df.columns
])
display(missing_values)


# COMMAND ----------

# ✅ Detect Duplicate Rows
duplicate_count = (
    products_df.groupBy(products_df.columns)
    .count()
    .filter("count > 1")
    .count()
)
print(f"Number of duplicate rows: {duplicate_count}")


# COMMAND ----------

# ✅ View Summary Statistics for Numeric Columns
summary_stats = products_df.describe()
display(summary_stats)


# COMMAND ----------

# ✅ View Data Types of Each Column
data_types = products_df.dtypes
display(data_types)


# COMMAND ----------

# MAGIC %md
# MAGIC 🧱 Create, Transform, and Load Products Table
# MAGIC
# MAGIC Markdown Explanation:
# MAGIC We’ll create a Silver-level Products table with structured fields,
# MAGIC then clean up text-based price columns by removing the “₹” symbol and commas,
# MAGIC finally casting them to integers for analytics.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products (
# MAGIC     Product_ID VARCHAR(50) PRIMARY KEY,
# MAGIC     Product_Name VARCHAR(255) NOT NULL,
# MAGIC     Product_Category VARCHAR(255),
# MAGIC     Product_Sub_Category VARCHAR(100),
# MAGIC     Product_Rating DOUBLE,
# MAGIC     Number_of_product_ratings DOUBLE,
# MAGIC     Discounted_Price INT,
# MAGIC     Actual_Price INT
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 🧩 Transformation: Clean Price Columns and Cast Data Types

# COMMAND ----------

from pyspark.sql.functions import regexp_replace, col

# ✅ Convert rating-related columns to numeric
products_df = products_df.withColumn("Product_Rating", col("Product_Rating").cast("double"))
products_df = products_df.withColumn("Number_of_product_ratings", col("Number_of_product_ratings").cast("double"))

# ✅ Clean ₹ symbols and commas, then cast to integer
products_df = (
    products_df.withColumn("Actual_Price", regexp_replace(col("Actual_Price"), "[₹,]", "").cast("int"))
               .withColumn("Discounted_Price", regexp_replace(col("Discounted_Price"), "[₹,]", "").cast("int"))
)

# Display the transformed DataFrame
display(products_df)


# COMMAND ----------

# Use this to change the datatype of the column
# %sql
# ALTER TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products
# ALTER COLUMN Product_Rating TYPE DOUBLE;


# COMMAND ----------

# Or use this for cast the datatype of the column
# from pyspark.sql.functions import col

# products_df = products_df.withColumn(
#     "Product_Rating",
#     col("Product_Rating").cast("double")   # or "string" based on existing schema
# )


# COMMAND ----------

spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products").printSchema()


# COMMAND ----------

# MAGIC %md
# MAGIC 💾 Load Cleaned Data into Silver Table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- show history to see recent changes
# MAGIC DESCRIBE HISTORY thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products;
# MAGIC

# COMMAND ----------

# — Replace current table with the old snapshot
# %sql
# CREATE OR REPLACE TABLE thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products
# AS
# SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products VERSION AS OF 9;


# COMMAND ----------

# ✅ Append the cleaned products data to the Silver Products table
products_df.write.mode("append").option("mergeSchema", "true").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 🧠 Optional Extra: Add Derived Columns for Analytics
# MAGIC
# MAGIC (Helps enhance Silver data model usefulness)

# COMMAND ----------

from pyspark.sql.functions import when

# Add a derived column: Price_Discount_Percentage
products_df = products_df.withColumn(
    "Discount_Percentage",
    when(col("Actual_Price") > 0, ((col("Actual_Price") - col("Discounted_Price")) / col("Actual_Price")) * 100).otherwise(0)
)

# Save back updated data with derived column
products_df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products"
)


# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Verification Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Count total records
# MAGIC SELECT COUNT(*) AS total_products FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products;
# MAGIC
# MAGIC -- Preview sample records
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 💳 Payment Methods Table
# MAGIC
# MAGIC 🧾 Markdown Explanation:
# MAGIC
# MAGIC The Payment Methods table stores various transaction methods such as Credit Card, Debit Card, UPI, Gift Card, etc.
# MAGIC This acts as a dimension table, providing descriptive details for payment-related facts.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payment_methods (
# MAGIC     PaymentMethodID VARCHAR(50) PRIMARY KEY,
# MAGIC     MethodName VARCHAR(255)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# ✅ Append payment method data from Bronze → Silver
# This ensures all valid payment types are available for joins in the payments fact table
payment_methods_df = spark.read.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payment_methods")



payment_methods_df.write.option("mergeSchema", "true").mode("append").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payment_methods"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 🧠 Optional Verification

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payment_methods
# MAGIC LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 🧮 Fact and Dimension Tables Creation
# MAGIC
# MAGIC 🧾 Markdown Explanation:
# MAGIC
# MAGIC Now we define additional Silver-level Fact and Dimension tables:
# MAGIC
# MAGIC Fact Tables: order_items, payments, returns — store measurable, transactional data.
# MAGIC
# MAGIC Dimension Table: addresses — provides contextual details about customers.
# MAGIC
# MAGIC These relationships allow building Star Schema Models later in the Gold layer.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: ORDER ITEMS
# MAGIC -- ==============================
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.order_items (
# MAGIC     OrderItemID STRING,
# MAGIC     OrderID STRING,
# MAGIC     ProductID STRING,
# MAGIC     Quantity INT
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: PAYMENTS
# MAGIC -- ==============================
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payments (
# MAGIC     PaymentID STRING,
# MAGIC     OrderID STRING,
# MAGIC     PaymentDate TIMESTAMP,
# MAGIC     GiftCardUsage STRING,
# MAGIC     GiftCardAmount DOUBLE,
# MAGIC     CouponUsage STRING,
# MAGIC     CouponAmount DOUBLE,
# MAGIC     PaymentMethodID STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: RETURNS
# MAGIC -- ==============================
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.returns (
# MAGIC     OrderID STRING,
# MAGIC     Return_reason STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: ORDER ITEMS
# MAGIC -- ==============================
# MAGIC CREATE TABLE if not EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.order_items (
# MAGIC     OrderItemID VARCHAR(50) PRIMARY KEY,
# MAGIC     OrderID VARCHAR(50),
# MAGIC     ProductID VARCHAR(50),
# MAGIC     Quantity INT,
# MAGIC     FOREIGN KEY (OrderID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders(OrderID),
# MAGIC     FOREIGN KEY (ProductID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products(Product_ID)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: PAYMENTS
# MAGIC -- ==============================
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payments (
# MAGIC     PaymentID VARCHAR(50) PRIMARY KEY,
# MAGIC     OrderID VARCHAR(50),
# MAGIC     PaymentDate TIMESTAMP,
# MAGIC     GiftCardUsage VARCHAR(30),
# MAGIC     GiftCardAmount DOUBLE,
# MAGIC     CouponUsage VARCHAR(30),
# MAGIC     CouponAmount DOUBLE,
# MAGIC     PaymentMethodID VARCHAR(50),
# MAGIC     FOREIGN KEY (OrderID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders(OrderID)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC
# MAGIC -- ==============================
# MAGIC -- FACT TABLE: RETURNS
# MAGIC -- ==============================
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.returns (
# MAGIC     OrderID VARCHAR(50),
# MAGIC     Return_reason VARCHAR(500),
# MAGIC     FOREIGN KEY (OrderID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders(OrderID)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 🏠 Addresses Dimension Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.addresses (
# MAGIC     AddressID VARCHAR(255) PRIMARY KEY,
# MAGIC     CustomerID VARCHAR(255),
# MAGIC     AddressLine1 VARCHAR(500),
# MAGIC     City VARCHAR(255),
# MAGIC     State VARCHAR(255),
# MAGIC     PinCode FLOAT,
# MAGIC     AddressType VARCHAR(255),
# MAGIC     FOREIGN KEY (CustomerID) REFERENCES thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers(CustomerID)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ⚙️ Transform and Load Data
# MAGIC
# MAGIC 🧾 Markdown Explanation:
# MAGIC
# MAGIC After table creation, we:
# MAGIC
# MAGIC Cast date fields properly (e.g., PaymentDate → TimestampType)
# MAGIC
# MAGIC Convert fields like PinCode to appropriate numeric types
# MAGIC
# MAGIC Append all data into Silver tables
# MAGIC
# MAGIC Perform verification queries

# COMMAND ----------

from pyspark.sql.types import TimestampType
from pyspark.sql.functions import col

# ✅ Cast PaymentDate to TimestampType for proper time-based analysis
payments_df = payments_df.withColumn("PaymentDate", payments_df["PaymentDate"].cast(TimestampType()))


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC 💾 Load All Fact Tables

# COMMAND ----------

# ✅ Load cleaned Payments data into Silver Payments table
payments_df.write.mode("append").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payments"
)



returns_df = spark.read.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.returns")



# Example: reading shipping tier data into a DataFrame
#shipping_tier_df = spark.read.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.shipping_tier")



# ✅ Load Returns data into Silver Returns table
returns_df.write.mode("append").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.returns"
)

# ✅ Load Order Items data into Silver Order Items table
order_items_df.write.mode("append").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.order_items"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 🏡 Transform and Load Addresses Table

# COMMAND ----------

# ✅ Convert PinCode column to float for consistency and proper numerical sorting/filtering
addresses_df = addresses_df.withColumn("PinCode", col("PinCode").cast("float"))

# ✅ Append the Address data into Silver table with schema merging
addresses_df.write.mode("append").option("mergeSchema", "true").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.addresses"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 🔍 Verification Step

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quick data validation
# MAGIC SELECT COUNT(*) AS total_addresses FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.addresses;
# MAGIC
# MAGIC -- View sample records
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.addresses LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC 🧠 Optional Extra Steps (Knowledge & Practice)
# MAGIC
# MAGIC ✅ Referential Integrity Validation (Optional but Good Practice)

# COMMAND ----------

# Check if all PaymentMethodIDs in payments_df exist in payment_methods_df
invalid_payment_methods = payments_df.join(
    payment_methods_df,
    payments_df.PaymentMethodID == payment_methods_df.PaymentMethodID,
    "left_anti"
)
display(invalid_payment_methods)  # Should be empty ideally


# COMMAND ----------

# Check if all OrderIDs in payments_df exist in orders_df
invalid_orders_in_payments = payments_df.join(
    orders_df,
    payments_df.OrderID == orders_df.OrderID,
    "left_anti"
)
display(invalid_orders_in_payments)


# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Optional: Add Derived Columns (Business-Enriched Silver Layer)

# COMMAND ----------

from pyspark.sql.functions import when, lit

# Add a flag column: 'Used_Coupon' → 'Yes'/'No'
payments_df = payments_df.withColumn(
    "Used_Coupon", when(col("CouponUsage") == "Yes", lit("Yes")).otherwise(lit("No"))
)

# Save enriched version (overwrite existing table)
payments_df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(
    "thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payments"
)


# COMMAND ----------

# MAGIC %md
# MAGIC 📊 Final Validation Query (All Tables Count Check)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'customers' AS table_name, COUNT(*) AS record_count FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.customers
# MAGIC UNION ALL
# MAGIC SELECT 'orders', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.orders
# MAGIC UNION ALL
# MAGIC SELECT 'order_items', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.order_items
# MAGIC UNION ALL
# MAGIC SELECT 'products', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.products
# MAGIC UNION ALL
# MAGIC SELECT 'payments', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payments
# MAGIC UNION ALL
# MAGIC SELECT 'returns', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.returns
# MAGIC UNION ALL
# MAGIC SELECT 'addresses', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.addresses
# MAGIC UNION ALL
# MAGIC SELECT 'payment_methods', COUNT(*) FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_db.payment_methods;
# MAGIC