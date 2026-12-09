# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql.window import Window as W

# COMMAND ----------

data = [
    ("O101", "C01", "  Ravi Kumar ", " Grocery ", "Low Fat", "2", "100.0", "10", "2026-01-05", "987-654-3210", " Hyderabad "),
    ("O102", "C02", "Priya Sharma", "Electronics", "Regular", "1", "500.0", "20", "05/01/2026", "9876543211", "Bangalore"),
    ("O103", "C01", "Ravi Kumar", " Grocery", "low fat", "3", None, "5", "2026/01/07", "987 654 3210", "Hyderabad"),
    ("O104", "C03", " Amit Verma ", "Clothing", "reg", "2", "200.0", None, "2026-01-08", "9876543212", " Chennai "),
    ("O105", "C04", "Sneha Reddy", "Electronics ", "Regular", None, "800.0", "15", "09-01-2026", "9876543213", "Hyderabad"),
    ("O106", "C02", "Priya Sharma", "Electronics", "LF", "4", "500.0", "10", "2026-01-10", "9876543211", "Bangalore"),
    ("O107", "C05", "  Kiran Rao", " Grocery ", "Low Fat", "2", None, "5", "11/01/2026", "987-654-3214", " Mumbai "),
    ("O108", "C03", "Amit Verma", "Clothing", "Regular", "5", "200.0", "10", "2026-01-12", "9876543212", "Chennai"),
    ("O109", "C06", "Meena Das", "Electronics", "reg", "1", "1000.0", "25", "13/01/2026", None, "Delhi"),
    ("O110", "C01", "Ravi Kumar", "Grocery", "Low Fat", "6", "100.0", "10", "2026-01-14", "9876543210", "Hyderabad"),
    ("O111", "C07", "Arjun Singh", "Clothing", "Regular", "2", "300.0", "10", "2026/01/15", "9876543215", "Pune"),
    ("O112", "C04", "Sneha Reddy", "Electronics", "Regular", "3", "800.0", "15", "16-01-2026", "9876543213", "Hyderabad"),
    ("O112", "C04", "Sneha Reddy", "Electronics", "Regular", "3", "800.0", "15", "16-01-2026", "9876543213", "Hyderabad"),
    ("O113", "C08", "  Neha Jain ", " Grocery ", "low fat", "2", "150.0", "5", "2026-01-18", "9876543216", " Delhi "),
    ("O114", "C02", "Priya Sharma", "Electronics", "Regular", "1", None, "20", "19/01/2026", "9876543211", "Bangalore"),
    ("O115", "C09", "Vikram Roy", "Clothing", "reg", "4", "250.0", "10", "2026-01-20", None, "Kolkata")
]


columns = [
    "order_id", "customer_id", "customer_name", "category",
    "item_fat_content", "quantity", "item_price", "discount",
    "order_date", "phone", "city"
]


df = spark.createDataFrame(data, columns)

# COMMAND ----------

df.display()

# COMMAND ----------

df.filter(F.col("item_price").isNull()).count()

# COMMAND ----------

df.select([
    F.sum(F.col(c).isNull().cast('int')).alias(c)
    for c in df.columns
]).show()

# COMMAND ----------

df.filter(F.col('quantity').isNull()).display()

# COMMAND ----------

df = df.withColumn('customer_name', F.trim(F.col('customer_name')))
df = df.withColumn('category',F.trim(F.col("category")))
df = df.withColumn('city', F.trim(F.col("city")))

# COMMAND ----------

df = df.withColumns({
    "customer_name" : F.trim(F.col("customer_name")),
    "category" : F.trim(F.col("category")),
    "city" : F.trim(F.col("city"))

})
df.display()

# COMMAND ----------

df.select("item_fat_content").distinct().show()

# COMMAND ----------

df = df.withColumn('item_fat_content', F.when(F.col('item_fat_content') == 'LF', 'Low Fat')
                                        .when(F.col("item_fat_content") == 'low fat', 'Low Fat')
                                        .when(F.col('item_fat_content') == 'reg', 'Regular')
                                        .otherwise(F.col('item_fat_content')))

df.display()

# COMMAND ----------

#HYD - Hyderabad, banglore - BEN. chennai - CHN, delhi - del, kolkata - kol, Mumbai - Mum

# COMMAND ----------

mappings = {
            'Hyderabad' : 'HYD',
            'Bangalore' : 'BENG',
            'Chennai' : 'CHN',
            'Delhi' : 'Del',
            'Kolkata' : 'Kol',
            'Mumbai' : 'Mub'
}
df = df.replace(mappings, subset=['city'])

# COMMAND ----------

df.display()

# COMMAND ----------

#regexp_replace

df = df.withColumn('phone',F.regexp_replace(F.col('phone'), "[^a-z0-9A-Z]", "")
                   )
df.display()

# COMMAND ----------

#yyyy-dd-MM, dd/MM/yyyy, yyyy/MM/dd, dd-MM-yyyy, MM/dd/yyyy, MM-dd-yyyy

# COMMAND ----------

df = df.withColumn(
    "order_date",
    F.coalesce(
        F.try_to_date(F.col("order_date"), 'dd/MM/yyyy'),
        F.try_to_date(F.col("order_date"), 'yyyy-dd-MM'),
        F.try_to_date(F.col("order_date"), 'yyyy/MM/dd'),
        F.try_to_date(F.col("order_date"), 'dd-MM-yyyy'),
        F.try_to_date(F.col("order_date"), 'MM/dd/yyyy'),
        F.try_to_date(F.col("order_date"), 'MM-dd-yyyy')
    )
)

df.printSchema()
df.display()

# COMMAND ----------

df.fillna('UNKNOWN').display()

# COMMAND ----------

df = df.withColumn('item_price', F.col('item_price').cast('double'))
df.fillna(300, subset=["item_price"]).display()

# COMMAND ----------

avg_item_price = df.select(F.round(F.avg(F.col('item_price')), 2)).collect()[0][0]
print(avg_item_price)

# COMMAND ----------

df = df.fillna(avg_item_price, subset = ['item_price'])
df.display()

# COMMAND ----------

df = df.withColumn('quantity', F.col('quantity').cast('integer'))
df.printSchema()

# COMMAND ----------

df = df.fillna(4, subset = ['quantity'])
df.display()

# COMMAND ----------

df = df.withColumn('discount', F.col('discount').cast('integer'))
df.printSchema()


# COMMAND ----------

df = df.fillna(4, subset = ['discount'])
df.display()

# COMMAND ----------

df = df.withColumn('gross', F.round(F.col('item_price') * F.col("quantity"),2))
df.display()

# COMMAND ----------

df = df.withColumn('gross_after_discount', F.round(F.col('gross') - (F.col('gross') * F.col('discount') / 100), 2))
df.display()

# COMMAND ----------

# DBTITLE 1,Cast phone to long
df = df.withColumn('phone', F.col("phone").cast('long'))
df.display()

# COMMAND ----------

df_custom = df.withColumn(
    "order_date",
    F.date_format(
        F.coalesce(
            F.try_to_date("order_date", "dd/MM/yyyy"),
            F.try_to_date("order_date", "yyyy-dd-MM"),
            F.try_to_date("order_date", "MM-dd-yyyy")
        ),
        "dd-MM-yyyy"
    )
)

# COMMAND ----------

df_custom.display()
#FIND THE CUSTOMERS WHO PLACED more than 1 order

# COMMAND ----------

#GROUPBY and AGGREGATIONS
#SUM,MIN,MAX, AVG,COUNT


# COMMAND ----------

df.select(F.count("*").alias('total_records')).show()

# COMMAND ----------

df.select(F.sum("quantity").alias('Totalquantitysold')).show()

# COMMAND ----------

df.select(F.sum("item_price")).alias("Totalcostsoldout").show()

# COMMAND ----------

df.select(F.avg("item_price").alias('Average_price')).show()

# COMMAND ----------

df.select(F.max('item_price').alias('highestprice')).show()

# COMMAND ----------

df.groupBy("category")\
    .agg(F.count('*').alias('Counts')).show()

# COMMAND ----------

df.groupBy("category")\
    .agg(F.count("order_id").alias('Total_orders'),
         F.sum('item_price').alias('Total_sold'),
         F.avg('item_price').alias('Avg_sold'),
         F.max('item_price').alias('max_price'),
         F.min('item_price').alias('min_price')).show()

# COMMAND ----------

#(***)

max_price = df.agg(F.max("item_price").alias("max_price")).collect()[0]["max_price"]
result_df = df.filter(F.col("item_price") == max_price)
result_df.show()
                

# COMMAND ----------

df.groupBy("category", "city").agg(F.sum('quantity').alias('Total_quantity'))\
    .filter(F.col("city") == 'HYD').show()

# COMMAND ----------

#CUSTOMER BEHAVIOUR

df.groupBy("customer_id", "category")\
    .agg(F.count("*").alias("total_orders"),
         F.sum("quantity").alias('total_quants')).show()

# COMMAND ----------

df.groupBy('customer_id')\
    .agg(F.countDistinct("order_id").alias('Total_orders'))\
         .filter(F.col('Total_orders') > 1).show()

# COMMAND ----------

#total revenue/gross by category

df.groupBy("category")\
    .agg(F.sum('gross').alias('Total_revenue'),
         F.sum('gross_after_discount').alias('profit')).show()

# COMMAND ----------

