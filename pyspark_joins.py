# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


employees = [
    (1,"Rahul", 10, 50000),
    (2,"Priya", 20, 60000),
    (3,"Kiran", 30, 45000),
    (4,"Sneha", 40,70000),
    (5,"Arjun", 50, 55000),
    (6,"Ravi", None, 40000)
]

employee_cols = ["emp_id", "emp_name", "dept_id", "salary"]
employees_df = spark.createDataFrame(employees, employee_cols)
employees_df.display()

# COMMAND ----------

departments = [
    (10, "IT"),
    (20, "HR"),
    (30, "Finance"),
    (60, "Marketing"),
    (70, "Sales")
]
department_cols = ["dept_id", "dept_name"]
departments_df = spark.createDataFrame(departments, department_cols)
departments_df.display()


# COMMAND ----------

#INNER JOIN
#LEFT JOIN
#RIGHT JOIN
#FULL OUTER JOIN
#LEFT SEMI JOIN
#LEFT ANTI JOIN

# COMMAND ----------

#INNER JOIN


inner_df = employees_df.join(departments_df, on = "dept_id" , how = "inner")\
    .select("emp_id", "emp_name", "salary", "dept_id","dept_name")
inner_df.display()

# COMMAND ----------

#LEFT JOIN

left_df = employees_df.join(departments_df, on = "dept_id", how = "left")
left_df.display()

# COMMAND ----------

#RIGHT JOIN
right_df = employees_df.join(departments_df, on = "dept_id", how = "right")
right_df.display()


# COMMAND ----------

#OUTER JOIN
full_df = employees_df.join(departments_df, on = "dept_id", how = "outer")
full_df.display()


# COMMAND ----------

#LEFT SEMI JOIN(***)

semi_df = employees_df.join(departments_df, on = "dept_id", how = "left_semi")
semi_df.display()


# COMMAND ----------

