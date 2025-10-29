# Databricks notebook source
# MAGIC %md
# MAGIC ### Drop Existing Gold Database If Available
# MAGIC ### 
# MAGIC Explanation:
# MAGIC
# MAGIC This command deletes the Gold layer database (amazon.gold_ecom) and all its tables (cascade keyword).
# MAGIC
# MAGIC It ensures a clean environment before recreating new gold tables.
# MAGIC
# MAGIC 💡 Note: This is usually done during development or reprocessing — avoid running this in production unless necessary.

# COMMAND ----------

# MAGIC %sql
# MAGIC drop schema if exists amazon.gold_ecom cascade;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Import PySpark Functions and Data Types
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC pyspark.sql.functions → gives access to built-in Spark SQL functions like col(), when(), lit(), expr(), etc.
# MAGIC
# MAGIC pyspark.sql.types → used for defining or manipulating schema fields and data types (like StringType, IntegerType).
# MAGIC
# MAGIC ✅ This prepares the environment for transformations in upcoming cells.

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *


# COMMAND ----------

# MAGIC %md
# MAGIC View Silver Layer Tables
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Lists all the tables available in the Silver layer database amazon.silver_ecom.
# MAGIC
# MAGIC Silver layer holds cleaned and standardized data, which will be used to create dimension and fact tables in the Gold layer.

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_layer_db

# COMMAND ----------

# MAGIC %md
# MAGIC Set Current Catalog and Schema
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Sets the working catalog to amazon.
# MAGIC
# MAGIC Then switches to the schema (or database) silver_ecom.
# MAGIC
# MAGIC All subsequent table references (without full paths) will default to this schema.

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com;
# MAGIC USE SCHEMA silver_db;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver Tables into DataFrames
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads all the Silver layer tables into Spark DataFrames for further processing.
# MAGIC
# MAGIC These DataFrames will later be used to build Gold layer dimension and fact tables.
# MAGIC
# MAGIC 💡 You can verify schema using:

# COMMAND ----------

# Load Silver Layer tables as Spark DataFrames
orders = spark.table("orders")
order_items = spark.table("order_items")
returns = spark.table("returns")
products = spark.table("products")
addresses = spark.table("addresses")
suppliers = spark.table("suppliers")
customers = spark.table("customers")
payment_methods = spark.table("payment_methods")
payments = spark.table("payments")
shipping_tier = spark.table("shipping_tier")

# COMMAND ----------

customers.printSchema()


# COMMAND ----------

orders.printSchema()

order_items.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Display Orders Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Displays the orders DataFrame in a tabular format in Databricks notebook UI.
# MAGIC
# MAGIC Helps quickly check data quality, column names, or null values before transformations.

# COMMAND ----------

orders.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Gold Layer Database
# MAGIC ### 
# MAGIC Explanation:
# MAGIC
# MAGIC Creates a new Gold layer schema/database named amazon.gold_ecom to store curated tables.
# MAGIC
# MAGIC This is where your final dimension and fact tables will reside.

# COMMAND ----------

# MAGIC %sql
# MAGIC create database IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db;

# COMMAND ----------

# MAGIC %md
# MAGIC  Customer_Dimension Table
# MAGIC Explanation:
# MAGIC
# MAGIC Markdown:  indicates next steps focus on Customer Dimension Table creation.

# COMMAND ----------

# MAGIC %md
# MAGIC **Create Customer_Dimension Table**
# MAGIC
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Creates a Delta table in the Gold layer named customer_dimension.
# MAGIC
# MAGIC customer_sk_key: surrogate key (unique identifier for each customer record).
# MAGIC
# MAGIC Other fields come directly from the Silver layer’s customers table.
# MAGIC
# MAGIC USING DELTA ensures ACID transactions and time travel support.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.customer_dimension (
# MAGIC     customer_sk_key STRING,
# MAGIC     Customer_ID STRING,
# MAGIC     FirstName STRING,
# MAGIC     LastName STRING,
# MAGIC     Email STRING,
# MAGIC     PhoneNumber LONG,
# MAGIC     DateOfBirth DATE,
# MAGIC     RegistrationDate DATE
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %md
# MAGIC Add Surrogate Key to Customer Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Loads the Silver layer’s customers table into a DataFrame.
# MAGIC
# MAGIC Adds a surrogate key customer_sk_key by generating a UUID for each record.
# MAGIC (UUID ensures globally unique identifier for each row.)

# COMMAND ----------

customers_silver_df = spark.table("customers")

# Add surrogate key (UUID)
customers_silver_df = customers_silver_df.withColumn("customer_sk_key", expr("uuid()"))


# COMMAND ----------

# MAGIC %md
# MAGIC View Sample Data
# MAGIC
# MAGIC This helps confirm that UUIDs are correctly generated for each row.

# COMMAND ----------

customers_silver_df.select("customer_sk_key", "CustomerID", "FirstName", "LastName").show(5, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC Merge Customer Data into Gold Layer
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Creates a temporary view (customer_silver_temp) to use in SQL.
# MAGIC
# MAGIC Performs a Delta MERGE (Upsert):
# MAGIC
# MAGIC If record already exists (Customer_ID match), it updates fields.
# MAGIC
# MAGIC If not, it inserts a new record with the surrogate key.
# MAGIC
# MAGIC Ensures incremental load between Silver and Gold layers.
# MAGIC
# MAGIC 💡 MERGE is key for slowly changing dimension (SCD Type 1) handling — it maintains the latest version of each customer record.

# COMMAND ----------

# Create temporary view for SQL operations
customers_silver_df.createOrReplaceTempView("customers_silver_temp")

# Merge data into the Gold layer (upsert)
spark.sql("""
MERGE INTO gold_layer_db.customer_dimension AS target
USING customers_silver_temp AS source
ON target.Customer_ID = source.CustomerID
WHEN MATCHED THEN
  UPDATE SET
    target.FirstName = source.FirstName,
    target.LastName = source.LastName,
    target.Email = source.Email,
    target.PhoneNumber = source.PhoneNumber,
    target.DateOfBirth = source.DateOfBirth,
    target.RegistrationDate = source.RegistrationDate
WHEN NOT MATCHED THEN
  INSERT (customer_sk_key, Customer_ID, FirstName, LastName, Email, PhoneNumber, DateOfBirth, RegistrationDate)
  VALUES (source.customer_sk_key, source.CustomerID, source.FirstName, source.LastName, source.Email, source.PhoneNumber, source.DateOfBirth, source.RegistrationDate)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Customer Dimension Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Displays all records in the newly created Customer Dimension table.
# MAGIC
# MAGIC Useful to verify that the merge worked correctly.

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from gold_layer_db.customer_dimension;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Payments_Dimensions Table
# MAGIC Explanation:
# MAGIC
# MAGIC Markdown header indicating next section creates and populates the Payments Dimension Table.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Create Payments Dimension Table**
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Creates payments_dimension Delta table in the Gold layer.
# MAGIC
# MAGIC Contains payment-related details and a surrogate key payment_sk_key.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF not EXISTs gold_layer_db.payments_dimension (
# MAGIC     payment_sk_key STRING PRIMARY KEY,
# MAGIC     PaymentID STRING,
# MAGIC     OrderID STRING,
# MAGIC     PaymentDate TIMESTAMP,
# MAGIC     PaymentMethodID STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add and Merge Payments Data
# MAGIC ### 
# MAGIC Explanation:
# MAGIC
# MAGIC Reads the payments table from the Silver layer.
# MAGIC
# MAGIC Adds a UUID surrogate key.
# MAGIC
# MAGIC Uses MERGE to perform an upsert into the Gold table:
# MAGIC
# MAGIC Updates existing payments.
# MAGIC
# MAGIC Inserts new payments.
# MAGIC
# MAGIC Ensures that the Payments Dimension Table remains synchronized with Silver data.

# COMMAND ----------

payments_silver_df = spark.table("payments") 

# Step 1: Add surrogate key (UUID)
payments_silver_df = payments_silver_df.withColumn("payment_sk_key", expr("uuid()"))

# Step 2: Register as temporary view
payments_silver_df.createOrReplaceTempView("payments_silver_temp")

# Step 3: Merge into gold payments_dimension table
spark.sql("""
MERGE INTO gold_layer_db.payments_dimension AS target
USING payments_silver_temp AS source
ON target.PaymentID = source.PaymentID
WHEN MATCHED THEN
  UPDATE SET
    target.OrderID = source.OrderID,
    target.PaymentDate = source.PaymentDate,
    target.PaymentMethodID = source.PaymentMethodID
WHEN NOT MATCHED THEN
  INSERT (payment_sk_key, PaymentID, OrderID, PaymentDate, PaymentMethodID)
  VALUES (source.payment_sk_key, source.PaymentID, source.OrderID, source.PaymentDate, source.PaymentMethodID)
""")


# COMMAND ----------

# MAGIC %md
# MAGIC Check Payment Dimension Count
# MAGIC
# MAGIC This helps confirm that the merge was successful and that records were loaded correctly.

# COMMAND ----------

spark.sql("SELECT COUNT(*) AS record_count FROM gold_layer_db.payments_dimension").display()


# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Summary (So Far)
# MAGIC
# MAGIC I have built two Gold Dimension Tables:
# MAGIC
# MAGIC customer_dimension
# MAGIC
# MAGIC payments_dimension
# MAGIC
# MAGIC Both are incrementally loaded from the Silver layer using MERGE logic and enhanced with surrogate keys for analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Orders_Dimension Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC The Orders Dimension Table stores order-level details such as customer, supplier, shipping tier, and channel.
# MAGIC
# MAGIC It is created in the Gold layer to provide structured, query-ready data for analytics.
# MAGIC
# MAGIC Each record is assigned a surrogate key (order_sk_key) for unique identification, independent of the raw OrderID.
# MAGIC
# MAGIC The table is stored in Delta format for ACID compliance and easy updates.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.orders_dimension (
# MAGIC     order_sk_key STRING,
# MAGIC     OrderID STRING,
# MAGIC     CustomerID STRING,
# MAGIC     OrderDate TIMESTAMP,
# MAGIC     ShippingTierID STRING,
# MAGIC     SupplierID STRING,
# MAGIC     OrderChannel STRING
# MAGIC ) USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Add and Prepare Orders Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Loads the orders table from the Silver layer.
# MAGIC
# MAGIC Generates a UUID surrogate key for each record.
# MAGIC
# MAGIC Creates a temporary view for use in SQL operations (like MERGE).

# COMMAND ----------

# Load the silver layer data
orders_silver_df = spark.table("silver_db.orders")

# Add a surrogate key (UUID) for each order
orders_silver_df = orders_silver_df.withColumn("order_sk_key", expr("uuid()"))

# Create a temporary SQL view for MERGE operation
orders_silver_df.createOrReplaceTempView("orders_silver_temp")


# COMMAND ----------

# MAGIC %md
# MAGIC 💡 Optional check:

# COMMAND ----------

orders_silver_df.select("order_sk_key", "OrderID", "CustomerID").show(5, truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge Orders Data into Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Performs an incremental MERGE from Silver → Gold.
# MAGIC
# MAGIC Updates existing records if the OrderID already exists.
# MAGIC
# MAGIC Inserts new records when no match is found.
# MAGIC
# MAGIC Keeps the Gold layer up to date with the latest Silver data.

# COMMAND ----------

orders_silver_temp = (
    orders_silver_df
    .withColumn("update_time", expr("current_timestamp()"))
    .orderBy(expr("update_time").desc())
    .dropDuplicates(["OrderID"])
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TEMP VIEW orders_silver_temp_deduped AS
SELECT *
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY OrderID ORDER BY update_time DESC) AS rn
  FROM orders_silver_temp
)
WHERE rn = 1
""")

spark.sql("""
MERGE INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.orders_dimension AS target
USING orders_silver_temp_deduped AS source
ON target.OrderID = source.OrderID
WHEN MATCHED THEN
  UPDATE SET
    target.CustomerID = source.CustomerID,
    target.OrderDate = source.OrderDate,
    target.ShippingTierID = source.ShippingTierID,
    target.SupplierID = source.SupplierID,
    target.OrderChannel = source.OrderChannel
WHEN NOT MATCHED THEN
  INSERT (order_sk_key, OrderID, CustomerID, OrderDate, ShippingTierID, SupplierID, OrderChannel)
  VALUES (source.order_sk_key, source.OrderID, source.CustomerID, source.OrderDate, source.ShippingTierID, source.SupplierID, source.OrderChannel)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Products_Dimension Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC The Products Dimension Table contains unique product details like category and subcategory.
# MAGIC
# MAGIC It enables descriptive analytics such as "sales by category" or "top-performing products."
# MAGIC
# MAGIC Each record includes a product_sk_key as a surrogate key.
# MAGIC
# MAGIC Stored in Delta format for efficient queries and upserts.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.products_dimension (
# MAGIC     product_sk_key STRING PRIMARY KEY,
# MAGIC     Product_ID STRING,
# MAGIC     Product_Name STRING,
# MAGIC     Product_Category STRING,
# MAGIC     Product_Sub_Category STRING
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Load and Prepare Products Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads the products table from the Silver layer.
# MAGIC
# MAGIC Adds a UUID surrogate key for uniqueness.
# MAGIC
# MAGIC This step ensures Gold data integrity and consistency.

# COMMAND ----------

# Reading the silver layer table into a DataFrame
products_silver_df = spark.table("silver_layer_db.products")

# Adding a surrogate key (UUID)
products_silver_df = products_silver_df.withColumn("product_sk_key", expr("uuid()"))


# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Temporary View for Products Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Registers the products DataFrame as a temporary SQL view.
# MAGIC
# MAGIC Allows SQL-based merging in the next step.

# COMMAND ----------

# Creating a temporary view for the products data
products_silver_df.createOrReplaceTempView("products_silver_temp")


# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge Products Data into Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Merges Silver layer data into the Gold products table.
# MAGIC
# MAGIC Updates product details if they already exist.
# MAGIC
# MAGIC Inserts new product entries when unmatched.
# MAGIC
# MAGIC Keeps the Products Dimension current and accurate.

# COMMAND ----------

# Applying the MERGE INTO operation
spark.sql("""
MERGE INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.products_dimension AS target
USING products_silver_temp AS source
ON target.Product_ID = source.Product_ID
WHEN MATCHED THEN
  UPDATE SET
    target.Product_Name = source.Product_Name,
    target.Product_Category = source.Product_Category,
    target.Product_Sub_Category = source.Product_Sub_Category
WHEN NOT MATCHED THEN
  INSERT (product_sk_key, Product_ID, Product_Name, Product_Category, Product_Sub_Category)
  VALUES (source.product_sk_key, source.Product_ID, source.Product_Name, source.Product_Category, source.Product_Sub_Category)
""")


# COMMAND ----------

# MAGIC %md
# MAGIC #### Load Products Data for Verification
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads the products table again for quick verification.
# MAGIC
# MAGIC This can be used to check schema or preview rows.

# COMMAND ----------

products_silver_df = spark.table("products")


# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Orders_Items_Dimension Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC The Order Items Dimension Table connects orders and products.
# MAGIC
# MAGIC It represents each item purchased in an order and supports detailed sales analytics.
# MAGIC
# MAGIC Each record gets a unique surrogate key order_items_sk_key.
# MAGIC
# MAGIC Stored in Delta format for durability and consistency.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.order_items_dimension (
# MAGIC     order_items_sk_key STRING PRIMARY KEY,
# MAGIC     OrderItemID STRING,
# MAGIC     OrderID STRING,
# MAGIC     ProductID STRING,
# MAGIC     Quantity_purchased INTEGER
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Load and Prepare Order Items Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Loads the Silver order_items data.
# MAGIC
# MAGIC Adds a surrogate key for unique identification.
# MAGIC
# MAGIC Prepares it for merging into the Gold dimension table.

# COMMAND ----------

# Reading the silver layer table into a DataFrame
order_items_silver_df = spark.table("silver_layer_db.order_items")

# Add surrogate key for each order item
order_items_silver_df = order_items_silver_df.withColumn("order_items_sk_key", expr("uuid()"))


# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge Order Items Data into Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Performs a Delta MERGE between Silver and Gold tables.
# MAGIC
# MAGIC Updates product or order references if changed.
# MAGIC
# MAGIC Inserts new order item records if not already present.
# MAGIC
# MAGIC Ensures the Order Items Dimension remains synchronized with Silver data.

# COMMAND ----------

# Creating a temporary view for the order items data
order_items_silver_df.createOrReplaceTempView("order_items_silver_temp")

# Applying the MERGE INTO operation
spark.sql("""
MERGE INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.order_items_dimension AS target
USING order_items_silver_temp AS source
ON target.OrderItemID = source.OrderItemID
WHEN MATCHED THEN
  UPDATE SET
    target.OrderID = source.OrderID,
    target.ProductID = source.ProductID
WHEN NOT MATCHED THEN
  INSERT (order_items_sk_key, OrderItemID, OrderID, ProductID)
  VALUES (source.order_items_sk_key, source.OrderItemID, source.OrderID, source.ProductID)
""")


# COMMAND ----------

# MAGIC %md
# MAGIC ### ✅ Summary of This Section
# MAGIC ### 
# MAGIC You’ve successfully built and populated three Gold layer dimension tables:
# MAGIC
# MAGIC orders_dimension – Order-level information
# MAGIC
# MAGIC products_dimension – Product details and categories
# MAGIC
# MAGIC order_items_dimension – Item-level details for each order
# MAGIC
# MAGIC Each table now includes surrogate keys and supports incremental updates from Silver to Gold using Delta MERGE.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🧩 Addresses_Dimension Table
# MAGIC ### 
# MAGIC Create the Gold Table
# MAGIC
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC This command creates the Addresses Dimension Table in the Gold Layer if it does not already exist.
# MAGIC
# MAGIC The Gold Layer is where clean, aggregated, and analytics-ready data resides.
# MAGIC
# MAGIC Each record represents an address related to a customer.
# MAGIC
# MAGIC The addresses_sk_key serves as a surrogate key, a unique identifier generated by the system to maintain consistency.
# MAGIC
# MAGIC Data type choices (like FLOAT for PinCode) help maintain data integrity for analytical queries.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.addresses_dimension (
# MAGIC     addresses_sk_key STRING,
# MAGIC     AddressID STRING,
# MAGIC     CustomerID STRING,
# MAGIC     AddressLine1 STRING,
# MAGIC     City STRING,
# MAGIC     State STRING,
# MAGIC     PinCode FLOAT,
# MAGIC     AddressType STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC #### Load and Prepare Silver Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads the addresses data from the Silver Layer, which holds cleaned and standardized data.
# MAGIC
# MAGIC Adds a UUID surrogate key using the expr("uuid()") function for uniqueness.
# MAGIC
# MAGIC Creates a temporary view addresses_silver_temp that allows SQL operations directly on this DataFrame.
# MAGIC
# MAGIC 💡 Learning Tip:
# MAGIC Temporary views act like virtual tables. They exist only for the session duration and are extremely useful when performing SQL-based transformations on PySpark DataFrames.

# COMMAND ----------

from pyspark.sql.functions import expr

# Correctly assign the dataframe from the specified table.
addresses_silver_df = spark.table('thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_layer_db.addresses')

# Add a new column with a generated UUID, using the `expr` function.
addresses_silver_df = addresses_silver_df.withColumn('addresses_sk_key', expr('uuid()'))

# Create or replace a temporary view for the dataframe.
addresses_silver_df.createOrReplaceTempView('addresses_silver_temp')

# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge Silver Data into Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Performs a MERGE (Upsert) operation — it updates existing rows and inserts new ones.
# MAGIC
# MAGIC WHEN MATCHED: If an address already exists (same AddressID), update all its fields with new data.
# MAGIC
# MAGIC WHEN NOT MATCHED: Insert a completely new record.
# MAGIC
# MAGIC This ensures the Gold table stays synchronized with the latest cleaned data from Silver.
# MAGIC
# MAGIC 💡 Learning Tip:
# MAGIC MERGE is crucial in Delta Lake pipelines because it combines insert and update logic, avoiding duplicates while maintaining historical consistency.

# COMMAND ----------

spark.sql("""
MERGE INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.addresses_dimension AS target
USING addresses_silver_temp AS source
ON target.AddressID = source.AddressID
WHEN MATCHED THEN
    UPDATE SET
        target.CustomerID = source.CustomerID,
        target.AddressLine1 = source.AddressLine1,
        target.City = source.City,
        target.State = source.State,
        target.PinCode = source.PinCode,
        target.AddressType = source.AddressType
WHEN NOT MATCHED THEN
    INSERT (addresses_sk_key, AddressID, CustomerID, AddressLine1, City, State, PinCode, AddressType)
    VALUES (
        source.addresses_sk_key, 
        source.AddressID, 
        source.CustomerID, 
        source.AddressLine1, 
        source.City, 
        source.State, 
        source.PinCode, 
        source.AddressType
    )
""")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 🔁 Returns_Dimension Table
# MAGIC Create the Gold Table
# MAGIC Explanation:
# MAGIC
# MAGIC Defines the Returns Dimension Table in the Gold Layer.
# MAGIC
# MAGIC Each record represents the reason a specific order was returned.
# MAGIC
# MAGIC The table uses a surrogate key (returns_sk_key) for unique identification.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.returns_dimension (
# MAGIC     returns_sk_key STRING,
# MAGIC     OrderID STRING,
# MAGIC     Return_reason STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prepare Silver Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads the returns data from the Silver Layer.
# MAGIC
# MAGIC Generates a UUID surrogate key for each return record.
# MAGIC
# MAGIC Creates a temporary SQL view to support SQL operations.

# COMMAND ----------

returns_silver_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_layer_db.returns")

returns_silver_df = returns_silver_df.withColumn("returns_sk_key", expr("uuid()"))

returns_silver_df.createOrReplaceTempView("returns_silver_temp")


# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge Silver Data into Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Performs an Upsert (MERGE) between Silver and Gold tables.
# MAGIC
# MAGIC Ensures that the returns_dimension table always reflects the most recent return information.
# MAGIC
# MAGIC If a new return record is found, it’s inserted automatically.
# MAGIC
# MAGIC 💡 Extra Insight:
# MAGIC Delta Lake’s MERGE maintains ACID transactions, ensuring atomicity and consistency, even with large-scale parallel operations — a major advantage in Databricks.

# COMMAND ----------

spark.sql("""
MERGE INTO thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.returns_dimension AS target
USING returns_silver_temp AS source
ON target.OrderID = source.OrderID
WHEN MATCHED THEN
  UPDATE SET 
    target.Return_reason = source.Return_reason
WHEN NOT MATCHED THEN
  INSERT (returns_sk_key, OrderID, Return_reason)
  VALUES (source.returns_sk_key, source.OrderID, source.Return_reason)
""")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 🕒 Time_Dimension Table
# MAGIC
# MAGIC #### Create the Gold Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC This table forms the Time Dimension, a crucial component in Data Warehousing for building time-based analytics.
# MAGIC
# MAGIC Each record represents a unique date and its attributes like day, month, quarter, and year.
# MAGIC
# MAGIC The Is_holiday flag helps analysts filter special dates for seasonal trend analysis.
# MAGIC
# MAGIC 💡 Learning Tip:
# MAGIC A well-designed Time Dimension enables powerful time-series reporting — such as monthly sales trends, quarterly growth, or holiday impacts on returns and orders.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.time_dimension (
# MAGIC     time_sk_key STRING,
# MAGIC     Time_Id STRING,
# MAGIC     Date DATE,
# MAGIC     Day_of_week STRING,
# MAGIC     Day_of_month INT,
# MAGIC     Month STRING,
# MAGIC     Month_num INT,
# MAGIC     Quarter STRING,
# MAGIC     Quarter_Num INT,
# MAGIC     Year INT,
# MAGIC     Is_holiday BOOLEAN
# MAGIC )
# MAGIC USING DELTA;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 📋 View Gold Layer Tables
# MAGIC
# MAGIC Explanation:
# MAGIC This command lists all the tables currently available in the Gold layer database.
# MAGIC
# MAGIC Helps verify whether all dimension tables have been created successfully.
# MAGIC
# MAGIC Useful for quick inspection before creating the Fact Table or Views.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 📥 Load Core Transactional Data from Silver Layer
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Reads order_items and products data from the Silver layer.
# MAGIC
# MAGIC These tables form the foundation for the Fact table since they contain key sales and product details.
# MAGIC
# MAGIC This ensures the Gold layer uses clean, curated data from the Silver layer.

# COMMAND ----------

# Load the data from the silver layer
order_items_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_layer_db.order_items")
products_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.silver_layer_db.products")



# COMMAND ----------

# MAGIC %md
# MAGIC #### 🧩 Load Dimension Tables from Gold Layer
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Loads key Dimension Tables like Orders, Customers, Payments, and Addresses.
# MAGIC
# MAGIC These dimensions enrich the transactional data with contextual business details.
# MAGIC
# MAGIC Used in building a Fact Table that connects multiple dimensions together.

# COMMAND ----------

# Load necessary dimension tables
orders_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.orders_dimension")
customers_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.customer_dimension")
payments_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.payments_dimension")
addresses_df = spark.table("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.addresses_dimension")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 🏗️ Build the Fact Sales Table
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Combines Order, Product, Customer, Payment, and Address data into a unified Fact Table.
# MAGIC
# MAGIC Uses joins across multiple dimensions to consolidate sales-related information.
# MAGIC
# MAGIC Calculates the Sales Amount dynamically using Quantity * Discounted_Price.
# MAGIC
# MAGIC Creates a unique surrogate key (fact_sales_sk_key) for each record using Spark’s monotonically_increasing_id().
# MAGIC
# MAGIC The resulting dataset is ready for analytical queries and dashboards.

# COMMAND ----------

# Join the tables to create the fact table
fact_sales_df = orders_df.alias("o") \
    .join(order_items_df.alias("oi"), col("o.OrderID") == col("oi.OrderID"), "left") \
    .join(products_df.alias("p"), col("oi.ProductID") == col("p.Product_ID"), "left") \
    .join(customers_df.alias("c"), col("o.CustomerID") == col("c.Customer_ID"), "left") \
    .join(payments_df.alias("pay"), col("o.OrderID") == col("pay.OrderID"), "left") \
    .join(addresses_df.alias("a"), col("o.CustomerID") == col("a.CustomerID"), "left") \
    .select(
        monotonically_increasing_id().alias("fact_sales_sk_key"),
        col("pay.PaymentID").alias("Payment_ID"),
        col("c.Customer_ID").alias("Customer_ID"),
        col("p.Product_ID").alias("Product_ID"),
        col("o.OrderID").alias("Order_ID"),
        col("a.AddressID").alias("Address_ID"),
        (col("oi.Quantity") * col("p.Discounted_Price")).alias("Sales_amount"),
        col("oi.Quantity").alias("Quantity_purchased"),
        col("p.Actual_Price").alias("Actual_price"),        
        col("p.Discounted_Price").alias("Discounted_price")    
    )


# COMMAND ----------

# MAGIC %md
# MAGIC #### 👀 Preview Fact Sales Data
# MAGIC
# MAGIC Explanation:
# MAGIC Displays the resulting Fact Sales DataFrame for validation.
# MAGIC
# MAGIC Allows checking column mappings, data types, and computed fields.
# MAGIC
# MAGIC Helps confirm the data looks consistent before saving to the Gold layer.

# COMMAND ----------

fact_sales_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC #### 💾 Save Fact Sales Table to Gold Layer
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Writes the prepared Fact Sales DataFrame into the Gold database as a Delta table.
# MAGIC
# MAGIC Uses overwrite mode to refresh the table with the latest data.
# MAGIC
# MAGIC Ensures the Fact Table is up-to-date and ready for reporting or aggregation.

# COMMAND ----------

# Write the fact_sales DataFrame to the gold layer
fact_sales_df.write.format("delta").mode("overwrite").saveAsTable("thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.fact_sales")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 🔍 Verify Fact Sales Table Data
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Displays all records from the Fact Sales Table.
# MAGIC
# MAGIC Used to confirm successful data write and correctness of relationships between dimensions.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.fact_sales;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 🌆 Create View: Total Sales by City
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Builds a SQL View that aggregates total sales amounts grouped by city.
# MAGIC
# MAGIC Joins the Fact Sales Table with the Addresses Dimension to extract location data.
# MAGIC
# MAGIC Helps analyze geographical sales performance easily in dashboards or reports.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.vw_total_sales_by_city AS
# MAGIC SELECT
# MAGIC     a.City AS city,
# MAGIC     SUM(f.Sales_amount) AS total_sales
# MAGIC FROM
# MAGIC     thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.fact_sales f
# MAGIC JOIN
# MAGIC     thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.addresses_dimension a ON f.Address_ID = a.AddressID
# MAGIC GROUP BY
# MAGIC     a.City;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 🧾 Display Total Sales by City
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Queries the previously created vw_total_sales_by_city view.
# MAGIC
# MAGIC Filters out cities with no recorded sales.
# MAGIC
# MAGIC Useful for validating the accuracy of aggregated sales data.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.vw_total_sales_by_city
# MAGIC WHERE total_sales IS NOT NULL;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 💳 Create View: Sales by Payment Method
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Creates a View summarizing sales by Payment Method.
# MAGIC
# MAGIC Calculates both number of transactions and total sales value for each method.
# MAGIC
# MAGIC Orders results by total sales in descending order for quick insights into preferred payment channels.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.vw_sales_by_payment_method AS
# MAGIC SELECT
# MAGIC     pm.PaymentMethodID AS payment_method,
# MAGIC     COUNT(f.fact_sales_sk_key) AS number_of_transactions,
# MAGIC     SUM(f.Sales_amount) AS total_sales
# MAGIC FROM
# MAGIC     thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.fact_sales f
# MAGIC JOIN
# MAGIC     thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.payments_dimension pm ON f.Payment_ID = pm.PaymentID
# MAGIC GROUP BY
# MAGIC     pm.PaymentMethodID
# MAGIC ORDER BY
# MAGIC     total_sales DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### 📈 Display Sales by Payment Method
# MAGIC
# MAGIC Explanation:
# MAGIC
# MAGIC Retrieves and displays the contents of the vw_sales_by_payment_method view.
# MAGIC
# MAGIC Useful for visual analysis and confirming that aggregation logic works correctly.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM thiruvengadam_k_databricks_npmentorskool_onmicrosoft_com.gold_layer_db.vw_sales_by_payment_method;
# MAGIC