# Databricks notebook source
from pyspark.sql.types import *
from pyspark.sql import functions as F


# COMMAND ----------

data = [
    ("E001", "Ravi Kumar", "25", "Male", "IT", "50000", "2023-01-15", "ravi@gmail.com", "9876543210", "Hyderabad"),
    ("E002", "Priya Sharma", "28", "Female", "HR", "60000", "15/02/2023", "priya@gmail.com", "+91-9876543211", "Bangalore"),
    ("E003", "  Kiran Reddy  ", "30", "MALE", " Finance ", "75000", "2023/03/10", "kiran@gmail.com", "98765-43212", "Hyderabad"),
    ("E004", "Anjali", "27", "female", "IT", "55000", "04-15-2023", "anjali@gmail.com", "(987) 654-3213", "Chennai"),
    ("E005", None, "32", "Male", "Sales", "65000", "2023-05-20", "unknown", "9876543214", "Mumbai"),
    ("E006", "Suresh", None, "Male", "IT", "70000", "2023-06-10", "suresh@gmail.com", "91 9876543215", "Hyddderabad"),
    ("E007", "Meena", "29", None, "HR", "58000", "2023-07-12", "meena@gmail.com", "98765abc16", "Pune"),
    ("E008", "Arjun", "26", "Male", None, "62000", "2023-08-18", "arjun@gmail.com", "98@76543217", "Delhi"),
    ("E009", "Divya", "31", "Female", "Finance", None, "2023-09-05", "divya@gmail.com", "9876#543218", "Chenai"),
    ("E010", "Rahul", "24", "Male", "IT", "48000", None, "rahul@gmail.com", "12345", "Mumbai"),
    ("E001", "Ravi Kumar", "25", "Male", "IT", "50000", "2023-01-15", "ravi@gmail.com", "9876543210", "Hyderabad"),
    ("E002", "Priya Sharma", "29", "Female", "HR", "65000", "2023-02-15", "priya@gmail.com", "+91-9876543211", "Banglore"),
    ("E011", "Vikram", "-5", "Male", "IT", "45000", "2023-11-10", "vikram@gmail.com", "0000000000", "Delhi"),
    ("E012", "Sneha", "150", "Female", "HR", "52000", "2023-12-01", "sneha@gmail.com", "+91 (98765) 43221", "Puna"),
    ("E013", "  aman  ", "26", "male", "it", "55000", "12/25/2023", "aman@gmail.com", "9876543222", " hyderabad "),
    ("E014", "Pooja", "27", "Female", "Sales", "-10000", "2024-01-15", "pooja@gmail.com", "987654321098", "Mumbye"),
    ("E015", "Nikhil", "abc", "Male", "Finance", "70000", "2024-02-30", "nikhil@gmail.com", "9876-543224", "Chennai"),
    ("E016", "Swathi", "28", "Female", "HR", "58000", "31-13-2024", "swathi@gmail.com", "98765 43225", "Pune"),
    ("E017", "Manoj", "35", "Male", "IT", "80000", "2024-03-10", "manojgmail.com", None, "Delhi"),
    ("E018", "Lakshmi", "29", "Female", "Sales", "62000", "2024-04-15", None, "   ", "Hyderabad"),
    ("E019", "Karthik", "32", "Male", "Finance", "75000", "2024-05-20", "karthik@gmail.com", "9876543228", "Bangalore"),
    ("E020", "   ", "25", "Male", "IT", "50000", "2024-06-10", " ", "98765abc229", "Chennai"),
    ("E021", "Naveen", "30", "Other", "HR", "65000", "2024-07-15", "naveen@gmail.com", "12345", "Mumbai"),
    ("E022", "Geetha", "27", "Female", "Marketing", "59000", "2024-08-20", "geetha@gmail.com", "9876543231", "Pune"),
    ("E023", "Ramesh", "33", "Male", "IT", "not_available", "2024-09-10", "ramesh@gmail.com", "9876543232", "Delhee"),
    ("E024", "Sanjay", "28", "Male", "Finance", "72000", "2024-10-15", "sanjay@gmail.com", "9876543233", "Hyderabad"),
    ("E025", "Deepa", "26", "Female", "HR", "61000", "2024-11-20", "deepa@gmail.com", "9876543234", "Bangalore"),
    ("E026", "Farhan", "31", "Male", "Sales", "68000", "2024-12-10", "farhan@gmail.com", "9876543235", "Chennai"),
    ("E027", "Ritu", "29", "Female", "IT", "63000", "2025-01-15", "ritu@gmail.com", "9876543236", "Mumbai"),
    ("E028", "Ajay", "34", "Male", "Finance", "78000", "2025-02-20", "ajay@gmail.com", "9876543237", "Pune"),
    ("E029", "Sonia", "27", "Female", "HR", "57000", "2025-03-10", "sonia@gmail.com", "9876543238", "Delhee"),
    ("E030", "Vamsi", "26", "Male", "IT", "56000", "2025-04-15", "vamsi@gmail.com", "9876543239", "Hyderabad"),
    ("E031", "Srinivas", "29", "Male", "IT", "65000", "2025-05-10", "srinivas@gmail.com", "9876543240", "Hyderabad"),
    ("E032", "Kavya", "26", "Female", "HR", "58000", "10/06/2025", "kavya@gmail.com", "9876543241", "Bangalore"),
    ("E033", "  Pradeep  ", "35", "MALE", " Finance ", "85000", "2025/07/15", "pradeep@gmail.com", "98765-43242", " Hyderabad "),
    ("E034", "Harika", "24", "female", "IT", "52000", "08-20-2025", "harika@gmail.com", "(987) 654-3243", "Chennai"),
    ("E035", None, "30", "Female", "Sales", "62000", "2025-09-10", "unknown", "9876543244", "Mumbye"),
    ("E036", "Chaitanya", None, "Male", "IT", "72000", "2025-10-15", "chaitanya@gmail.com", "91 9876543245", "Hyderabad"),
    ("E037", "Pallavi", "28", None, "HR", "59000", "2025-11-20", "pallavi@gmail.com", "98765abc46", "Pune"),
    ("E038", "Aditya", "27", "Male", None, "64000", "2025-12-10", "aditya@gmail.com", "98@76543247", "Delhi"),
    ("E039", "Shalini", "32", "Female", "Finance", None, "2026-01-05", "shalini@gmail.com", "9876#543248", "Chennai"),
    ("E040", "Kiran", "150", "Male", "IT", "55000", "2026-02-15", "kiran@gmail.com", "9876543249", "Mumbai"),
    ("E041", "Rohit", "-10", "Male", "Sales", "45000", "2026-03-10", "rohit@gmail.com", "9876543250", "Bangalore"),
    ("E042", "Anusha", "25", "FEMALE", "hr", "60000", "15/04/2026", "anusha@gmail.com", "+91-9876543251", "Pune"),
    ("E043", "  Sandeep  ", "33", "male", " it ", "70000", "2026/05/20", "sandeep@gmail.com", "9876543252", " hyderabad "),
    ("E044", "Divya Sri", "abc", "Female", "Finance", "75000", "2026-06-15", "divyasri@gmail.com", "9876543253", "Chennai"),
    ("E045", "Naveen Kumar", "29", "Male", "IT", "-5000", "2026-07-10", "naveenkumar@gmail.com", "9876543254", "Delhee"),
    ("E046", "Tejaswini", "27", "Female", "HR", "62000", "2026-13-15", "tejaswini@gmail.com", "9876543255", "Mumbai"),
    ("E047", "Abhishek", "31", "Male", "Sales", "68000", "31-12-2026", "abhishek@gmail.com", None, "Puna"),
    ("E048", "Madhavi", "28", "Female", "Finance", "71000", "2026-08-20", None, " ", "Bangalore"),
    ("E049", "Rakesh", "36", "Male", "IT", "not_available", "2026-09-10", "rakesh@gmail.com", "9876543258", "Hyderabad"),
    ("E050", "   ", "25", "Male", "IT", "50000", "2026-10-15", " ", "98765abc259", "Chennai"),
    ("E051", "Vijay", "30", "Other", "HR", "65000", "2026-11-10", "vijay@gmail.com", "12345", "Mumbai"),
    ("E052", "Keerthi", "26", "Female", "Marketing", "59000", "2026-12-01", "keerthi@gmail.com", "9876543261", "Puna"),
    ("E053", "Manasa", "27", "Female", "IT", "57000", "2026-12-15", "manasa@gmail.com", "9876543262", "Delhi"),
    ("E054", "Aravind", "34", "Male", "Finance", "80000", "2026-11-25", "aravind@gmail.com", "9876543263", "Hyderabad"),
    ("E055", "Priya Sharma", "28", "Female", "HR", "60000", "2023-02-15", "priya@gmail.com", "+91-9876543211", "Bangalore"),
    ("E056", "Rahul", "24", "Male", "IT", "48000", None, "rahul@gmail.com", "12345", "Mumbai"),
    ("E057", "  Nandini  ", "29", "female", " sales ", "63000", "2026-10-20", "nandini@gmail.com", "9876543266", " Chennai "),
    ("E058", "Sai Teja", "45", "Male", "IT", "95000", "2026-09-15", "saiteja@gmail.com", "9876543267", "Bangalore"),
    ("E059", "Bhavana", "22", "Female", "HR", "42000", "2026-08-10", "bhavana@gmail.com", "9876543268", "Puna"),
    ("E060", "Vamsi", "26", "Male", "IT", "56000", "2025-04-15", "vamsi@gmail.com", "9876543239", "Hyderabad")
]

columns = ["EmployeeID", "EmployeeName", "Age", "Gender", "Department", "Salary", "JoiningDate", "Email", "Phone", "city"]

df = spark.createDataFrame(data,columns)

# COMMAND ----------

df.display()

# COMMAND ----------

df.select(F.col('EmployeeID'),F.col("EmployeeName")).display()

# COMMAND ----------

df = df.withColumn('EmployeeName', F.trim(F.col('EmployeeName')))
df.display()

# COMMAND ----------

df = df.withColumn('age', F.regexp_replace(F.col('Age'), '[^0-9]', ''))
df.display()


# COMMAND ----------

df = df.withColumn('Gender', F.initcap(F.col("Gender")))
df.display()

# COMMAND ----------

df = df.withColumn('Gender', F.when(F.col('Gender') == 'Other', 'UNKNOWN')
                              .otherwise(F.col("Gender")))

df.display()

# COMMAND ----------

df.select(F.col("Department")).distinct().show()

# COMMAND ----------

df = df.withColumn('Department', F.trim(F.col("Department")))
df = df.withColumn('Department', F.upper(F.col('Department')))

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn('Salary', F.regexp_replace(F.col('Salary'), '[^0-9]', ''))


# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn("age", F.when(F.col("age") == "",None)
                           .otherwise(F.col('age').cast('int')))
df.display()

# COMMAND ----------

df = df.withColumn("Salary", F.expr("try_cast(Salary as int)"))
df.display()

# COMMAND ----------

#yyyy-MM-dd, dd/MM/yyyy, yyyy/MM/dd, MM-dd-yyyy,MM/dd/yyyy, dd-MM-yyyy,

# COMMAND ----------

df = df.withColumn("JoiningDate", F.coalesce(F.try_to_timestamp("joiningDate", F.lit('yyyy-MM-dd')),
                                    F.try_to_timestamp("joiningDate", F.lit('dd/MM/yyyy')),
                                    F.try_to_timestamp("joiningDate", F.lit('yyyy/MM/dd')),
                                    F.try_to_timestamp("joiningDate", F.lit('MM-dd-yyyy')),
                                    F.try_to_timestamp("joiningDate", F.lit('MM/dd/yyyy')),
                                    F.try_to_timestamp("joiningDate", F.lit('dd-MM-yyyy'))).cast("date")   
)

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.filter(F.col("Email").rlike(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9-]+\.[A-Za-z]{2,}+$")).select("Email").display()

# COMMAND ----------

df = df.withColumn("Email", F.when(F.col("Email").rlike(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9-]+\.[A-Za-z]{2,}+$"),F.lower(F.trim(F.col("Email"))))
                             .otherwise(None))

df.display()

# COMMAND ----------

df = df.withColumn("Phone", F.regexp_replace(F.trim(F.col("Phone")), r"[^0-9]", ""))
df.display()

# COMMAND ----------

df = df.withColumn("Phone", F.when(F.col("Phone").rlike(r"^91[6-9][0-9]{9}$"),F.expr("substring(Phone, 3, 10)"))
                                   .otherwise(F.col("Phone")))
df.display()


# COMMAND ----------

df = df.withColumn(
    "Phone",
    F.when(
        F.col("Phone").rlike(r"^[6-9][0-9]{9}$"),
        F.col("Phone")
    ).otherwise(None)
)

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn("EmployeeName", F.when(F.col("EmployeeName") == "",None)
                           .otherwise(F.col('EmployeeName')))


# COMMAND ----------

df.select(F.col("city")).distinct().display()

# COMMAND ----------

df = df.withColumn('city', F.trim(F.col("city")))
df.display()

# COMMAND ----------

city_mapping = {
    "Hyddderabad" : "Hyderabad",
    "hyderabad"  : "Hyderabad",
    "Banglore" : "Bangalore",
    "Chenai" : "Chennai",
    "Puna" : "Pune",
    "Mumbye" : "Mumbai",
    "Delhee" : "Delhi"
}

# COMMAND ----------

df = df.replace(city_mapping, subset=["city"])
df.display()

# COMMAND ----------

df = df.withColumn("Age", F.when((F.col("Age") >= 18) & (F.col("Age") <= 60), F.col("Age"))
                           .otherwise(None))
df.display()

# COMMAND ----------

invalid_df = df.filter(F.col("Age").isNull() | (F.col("Age") < 18) | (F.col("Age") > 60))
valid_df = df.filter((F.col("Age") >= 18) & (F.col("Age") <= 60))


# COMMAND ----------

df.filter(F.col("Gender").isin("Male","Female","Other")).display()

# COMMAND ----------

df.filter(~F.col("Gender").isin("Male", "Female", "Other")).display()

# COMMAND ----------

df.filter(F.col("Department").isin("IT")).display()

# COMMAND ----------

df.filter(F.col("Age").isNull()).count()

# COMMAND ----------

df.filter(F.col("Age").isNull() | F.col("Salary").isNull()).display()

# COMMAND ----------

df.filter(F.col("Age").isNull() & F.col("Salary").isNull()).display()

# COMMAND ----------

df = df.withColumn("Country", F.lit('India'))
df.display()

# COMMAND ----------

df = df.withColumn("Age_status",F.when((F.col("Age") >= 18) & (F.col("Age") <= 60), F.lit("Valid"))
                                 .otherwise(F.lit("Invalid")))
df.display()

# COMMAND ----------

#ORDERBY / SORT
#ASC, #DESC
df.orderBy(F.col("Age").asc()).display()

# COMMAND ----------

df.orderBy(F.col("Age").asc(), F.col("Salary").desc()).display()

# COMMAND ----------

df.sort([F.col("Age"), F.col("Salary")], ascending = [True,False]).show()

# COMMAND ----------

df.limit(10).show()

# COMMAND ----------

df.orderBy(F.col("Salary").desc()).limit(5).show()

# COMMAND ----------

#DROP
df_dropmail = df.drop("Email")
df_dropmail.show(20)

# COMMAND ----------

df_inva = df.drop("Email", "Phone", "city")
df_inva.show(20)

# COMMAND ----------

#DROP DUPLICATES

df.count()

# COMMAND ----------

df_inm = df.dropDuplicates()
df_inm.count()

# COMMAND ----------

df.groupBy(*df.columns)\
    .count()\
        .filter(F.col("count") > 1).show()

# COMMAND ----------

df.groupBy("EmployeeID")\
    .count()\
        .filter(F.col("count") > 1).select("EmployeeID").show()

# COMMAND ----------

df.count()

# COMMAND ----------

df_pv = df.dropDuplicates(["EmployeeID"])
df_pv.count()

# COMMAND ----------

df_rv = df.dropDuplicates(["EmployeeID","EmployeeName"])
df_rv = df.exceptAll(df_rv)
df_rv.display()

# COMMAND ----------

#****
# 
result = df.join(df_pv, on = df.columns, how = 'left_anti')
result.display()

# COMMAND ----------

