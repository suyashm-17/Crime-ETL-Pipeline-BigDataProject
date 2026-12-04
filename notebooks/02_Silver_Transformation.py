# Databricks notebook source
base_path = "/Volumes/chicago_crime_project/bronze/raw_csv/"

years = range(2020, 2027)

dataframes = []

for year in years:

    path = f"{base_path}crimes_{year}.csv"

    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .csv(path)
    )

    dataframes.append(df)
    print(f"Loaded {year} data")

print("Yearly DataFrames loaded:", len(dataframes))

# COMMAND ----------

# Combine all 7 dataframes
# unionByName().
# It combines DataFrames row-wise, matching columns by their names rather than their positions.

from functools import reduce

df_combined = reduce(
    lambda df1, df2: df1.unionByName(df2),
    dataframes
)

print("Combined DataFrame created!")
print("Total columns:", len(df_combined.columns))



# COMMAND ----------

# Verification before transformation

print("Total records:", df_combined.count())
print(df_combined.columns)

df_combined.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp

# COMMAND ----------

df_silver = (
    df_combined
    .withColumn("date", to_timestamp(col("date")))
    .withColumn("updated_on", to_timestamp(col("updated_on")))
    .withColumn("arrest", col("arrest").cast("boolean"))
    .withColumn("domestic", col("domestic").cast("boolean"))
    .withColumn("beat", col("beat").cast("integer"))
    .withColumn("district", col("district").cast("integer"))
    .withColumn("ward", col("ward").cast("integer"))
    .withColumn("community_area", col("community_area").cast("integer"))
    .withColumn("year", col("year").cast("integer"))
    .withColumn("x_coordinate", col("x_coordinate").cast("integer"))
    .withColumn("y_coordinate", col("y_coordinate").cast("integer"))
    .withColumn("latitude", col("latitude").cast("double"))
    .withColumn("longitude", col("longitude").cast("double"))
)

df_silver.printSchema()

# COMMAND ----------

print("Total records:", df_silver.count())
print("Unique IDs:", df_silver.select("id").distinct().count())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Save the Silver table as Delta
# MAGIC CREATE SCHEMA IF NOT EXISTS chicago_crime_project.silver;

# COMMAND ----------

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("chicago_crime_project.silver.crimes_silver")

# COMMAND ----------

df_check = spark.table("chicago_crime_project.silver.crimes_silver")

print("Total records:", df_check.count())

display(df_check.limit(10))

# COMMAND ----------

# check null values in each col

from pyspark.sql.functions import col, sum, when

df_silver.select(
    *[
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df_silver.columns
    ]
).display()

# COMMAND ----------

df_check.filter(
    col("id").isNull() |
    col("date").isNull() |
    col("primary_type").isNull()
).count()

# COMMAND ----------

df_silver = df_silver.fillna({
    "location_description": "Unknown"
})

df_silver.filter(
    col("location_description").isNull()
).count()

# COMMAND ----------

# save the updated silver table data

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("chicago_crime_project.silver.crimes_silver")

# COMMAND ----------

