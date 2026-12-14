# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql.window import Window

employees = [
    (1, "Rahul", "IT", 80000, "Hyderabad", "2021-01-15", 5),
    (2, "Priya", "IT", 90000, "Bangalore", "2020-03-10", 6),
    (3, "Kiran", "IT", 75000, "Hyderabad", "2022-06-20", 3),
    (4, "Sneha", "IT", 90000, "Chennai", "2019-11-05", 7),
    (5, "Arjun", "IT", 65000, "Pune", "2023-02-12", 2),
    (6, "Divya", "IT", 75000, "Hyderabad", "2022-01-18", 4),
    (7, "Vikram", "IT", 100000, "Bangalore", "2018-07-22", 9),
    (8, "Anjali", "IT", 85000, "Chennai", "2021-09-14", 5),
    (9, "Manoj", "IT", 65000, "Pune", "2023-05-08", 2),
    (10, "Pooja", "IT", 95000, "Hyderabad", "2019-04-25", 7),

    (11, "Ravi", "HR", 55000, "Hyderabad", "2021-02-10", 5),
    (12, "Meena", "HR", 60000, "Bangalore", "2020-05-15", 6),
    (13, "Suresh", "HR", 50000, "Chennai", "2022-08-12", 3),
    (14, "Kavya", "HR", 65000, "Pune", "2019-12-20", 7),
    (15, "Ajay", "HR", 55000, "Hyderabad", "2023-03-05", 2),
    (16, "Neha", "HR", 70000, "Bangalore", "2018-06-18", 9),
    (17, "Varun", "HR", 60000, "Chennai", "2021-10-22", 5),
    (18, "Swathi", "HR", 50000, "Pune", "2022-04-11", 4),
    (19, "Nikhil", "HR", 75000, "Hyderabad", "2019-07-09", 7),
    (20, "Asha", "HR", 65000, "Bangalore", "2020-09-16", 6),

    (21, "Vijay", "Finance", 70000, "Hyderabad", "2021-01-12", 5),
    (22, "Lakshmi", "Finance", 80000, "Bangalore", "2019-03-19", 7),
    (23, "Ramesh", "Finance", 65000, "Chennai", "2022-07-21", 3),
    (24, "Sowmya", "Finance", 80000, "Pune", "2020-11-14", 6),
    (25, "Harish", "Finance", 60000, "Hyderabad", "2023-01-08", 2),
    (26, "Deepa", "Finance", 90000, "Bangalore", "2018-05-25", 9),
    (27, "Tarun", "Finance", 70000, "Chennai", "2021-08-17", 5),
    (28, "Nandini", "Finance", 65000, "Pune", "2022-02-28", 4),
    (29, "Mohan", "Finance", 95000, "Hyderabad", "2019-06-13", 7),
    (30, "Geetha", "Finance", 75000, "Bangalore", "2020-10-05", 6),

    (31, "Santosh", "Sales", 45000, "Hyderabad", "2021-04-10", 5),
    (32, "Swathi", "Sales", 50000, "Bangalore", "2020-02-15", 6),
    (33, "Pavan", "Sales", 55000, "Chennai", "2022-09-20", 3),
    (34, "Rekha", "Sales", 45000, "Pune", "2019-10-12", 7),
    (35, "Gopal", "Sales", 60000, "Hyderabad", "2023-04-05", 2),
    (36, "Bhavya", "Sales", 50000, "Bangalore", "2018-08-18", 9),
    (37, "Chandu", "Sales", 55000, "Chennai", "2021-12-22", 5),
    (38, "Sravani", "Sales", 65000, "Pune", "2022-03-11", 4),
    (39, "Mahesh", "Sales", 60000, "Hyderabad", "2019-05-09", 7),
    (40, "Harika", "Sales", 70000, "Bangalore", "2020-07-16", 6),

    (41, "Abhi", "Marketing", 60000, "Hyderabad", "2021-06-12", 5),
    (42, "Teja", "Marketing", 65000, "Bangalore", "2020-04-19", 6),
    (43, "Sanjana", "Marketing", 55000, "Chennai", "2022-05-21", 3),
    (44, "Naveen", "Marketing", 70000, "Pune", "2019-09-14", 7),
    (45, "Madhavi", "Marketing", 60000, "Hyderabad", "2023-06-08", 2),
    (46, "Charan", "Marketing", 75000, "Bangalore", "2018-04-25", 9),
    (47, "Keerthi", "Marketing", 65000, "Chennai", "2021-07-17", 5),
    (48, "Praveen", "Marketing", 55000, "Pune", "2022-10-28", 4),
    (49, "Anusha", "Marketing", 80000, "Hyderabad", "2019-08-13", 7),
    (50, "Karthik", "Marketing", 70000, "Bangalore", "2020-12-05", 6)
]

columns = [
    "emp_id",
    "emp_name",
    "department",
    "salary",
    "city",
    "joining_date",
    "experience"
]

employees_df = spark.createDataFrame(employees, columns)

employees_df = employees_df.withColumn(
    "joining_date",
    F.to_date("joining_date", "yyyy-MM-dd")
)

print("Total employee records:", employees_df.count())

display(employees_df)


# COMMAND ----------

#window function in pyspark is a function that performs calculations across a group of related rows while retaining the individual rows in a dataframe

# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy(F.col('salary').desc())
ROWNUMBER,  RANK, DENSERANK
100000 - 1   1  1
90000 - 2    2  2 
80000 - 3    3  3
80000 - 4   3   3
70000 - 5   5   4


# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy(F.col('salary').desc())

df_row = employees_df.withColumn("row_number_ranks", F.row_number().over(window_spec))
df_row.display()

# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy(F.col('salary').desc())

df_row = employees_df.withColumn("row_number_ranks", F.row_number().over(window_spec))\
    .filter(F.col('row_number_ranks') <= 2)

df_row.display()

# COMMAND ----------

window_spec = Window.orderBy(F.col('salary').desc())

df_row1 = employees_df.withColumn("row_number_ranks", F.row_number().over(window_spec))
df_row1.display()

# COMMAND ----------

df_row = employees_df.withColumn("dense_ranks", F.dense_rank().over(Window.partitionBy('department').orderBy(F.col('salary').desc())))
df_row.display()

# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy(F.col('salary').desc())

df_row = employees_df.withColumn("dense_ranks", F.dense_rank().over(Window.partitionBy('department').orderBy(F.col('salary').desc())))\
    .filter(F.col('dense_ranks') == 1)

df_row.display()

# COMMAND ----------

df_row = employees_df.withColumn("ranks", F.rank().over(Window.partitionBy('department').orderBy(F.col('salary').desc())))
df_row.display()

# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy('joining_date')
df = employees_df.withColumn('previous_salary', F.lag('salary').over(window_spec))
df.select("emp_name","department","salary","previous_salary").display()


# COMMAND ----------

window_spec = Window.partitionBy('department').orderBy('joining_date')
df = employees_df.withColumn('next_salary', F.lead('salary').over(window_spec))
df.select("emp_name","department","salary","next_salary").display()

# COMMAND ----------

#Cummulative salary (SUM)
window_spec = Window.partitionBy('department').orderBy("joining_date")
df_sum = employees_df.withColumn('running_salary', F.sum('salary').over(window_spec))
df_sum.display()

#AVerage
indow_spec = Window.partitionBy('department')
df_avg = employees_df.withColumn('dept_salary', F.avg('salary').over(window_spec))
df_avg.display()





Q1. Find the highest-paid employee in each department.

Concept: ROW_NUMBER / RANK


Q2. Find the second-highest salary in each department.

Concept: DENSE_RANK


Q3. Find the top 3 highest-paid employees in each department.

Concept: DENSE_RANK


Q4. Calculate the average salary of each department without using GROUP BY.

Concept: AVG 


Q5. Calculate cumulative salary department-wise based on joining date.

Concept: SUM 


Q6. Compare an employee's salary with the previous employee.

Concept: LAG


Q7. Display the next employee's joining date.

Concept: LEAD


Q8. Find employees earning more than their department's average salary.

Concept: AVG OVER + FILTER


Q10. Find the difference between an employee's salary and the previous employee's salary.

Concept: LAG + subtractio
