# Databricks notebook source
df.groupBy("Department").agg(F.max("salary").alias("highest_salary"))

# COMMAND ----------

# MAGIC %md
# MAGIC A window function performs a calculation across a set of related rows called a WINDOW, without collapsing those rows into one record.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window as W

# COMMAND ----------

#104	Anjali	HR	55000	4

# COMMAND ----------

data = [
    (101, "Ravi",   "IT",      50000),
    (102, "Priya",  "HR",      60000),
    (116, 'Rajat',  'HR',      60000),
    (103, "Kiran",  "IT",      70000),
    (104, "Anjali", "HR",      55000),
    (105, "Suresh", "IT",      50000),
    (106, "Meena",  "HR",      75000),
    (107, "Arjun",  "IT",      65000),
    (108, "Divya",  "HR",      60000),
    (109, "Rahul",  "Finance", 80000),
    (110, "Sneha",  "Finance", 70000),
    (111, "Vikram", "Finance", 80000),
    (112, "Pooja",  "Finance", 65000),
    (113, "Manoj",  "IT",      45000),
    (114, "Kavya",  "HR",      50000),
    (115, "Ajay",   "Finance", 60000)
]
col = ["emp_id",'emp_name','dept','salary']
df = spark.createDataFrame(data, col)
df.display()


# COMMAND ----------

#window.partitionBy('dept') - defines a window
#orderBy('salary') - defines the order of records

#ROW_NUMBER, DENSE_RANK, RANK

# COMMAND ----------

window_spec = W.partitionBy('dept').orderBy(F.col('salary').desc())
df = df.withColumn('RowNum', F.row_number().over(window_spec))
df.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC with cte_name as (select e.*,
# MAGIC row_number() over(partition by dept order by salary desc) as ranks
# MAGIC from employee_df)
# MAGIC select * from cte_name where ranks <=3;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from (select e.*,
# MAGIC row_number() over(partition by dept order by salary desc) as ranks
# MAGIC from employee_df e) x
# MAGIC where x.ranks <= 3;
# MAGIC

# COMMAND ----------

df = df.withColumn('RowNum', F.row_number().over(W.partitionBy('dept').orderBy(F.col('salary').desc())))
df.orderBy(F.col('dept').desc()).display()


# COMMAND ----------

df.withColumn('RowNum', F.row_number().over(W.partitionBy('dept').orderBy(F.col('salary').desc())))\
    .filter(F.col("RowNum") <= 3).display()


# COMMAND ----------

# MAGIC %md
# MAGIC select e.*,
# MAGIC row_number over(order by salary desc)

# COMMAND ----------

window = W.orderBy(F.col('salary').desc())
df.withColumn('RowNUm', F.row_number().over(window)).display()

# COMMAND ----------

df.withColumn('RowNum', F.dense_rank().over(W.partitionBy('dept').orderBy(F.col('salary').desc()))).display()


# COMMAND ----------

df.withColumn('RowNum', F.rank().over(W.partitionBy('dept').orderBy(F.col('salary').desc()))).display()


# COMMAND ----------

