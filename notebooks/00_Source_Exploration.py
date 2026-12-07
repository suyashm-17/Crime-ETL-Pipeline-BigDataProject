# Databricks notebook source
# imports and configurations

import requests
import csv
from io import StringIO

API_URL = "https://data.cityofchicago.org/resource/ijzp-q8t2.csv"
# API_URL = "https://data.cityofchicago.org/api/v3/views/ijzp-q8t2/query.csv"
BRONZE_PATH = "/Volumes/chicago_crime_project/bronze/raw_csv/"

BATCH_SIZE = 4000

# COMMAND ----------

# verification: If Databricks can access the Chicago data portal.

# import requests

# url = "https://data.cityofchicago.org/resource/ijzp-q8t2.csv"

# response = requests.get(url, params={"$limit": 5})

# print("Status:", response.status_code)
# print(response.text[:500])

# COMMAND ----------

# Test yearwise filtering 

# response = requests.get(
#     url,
#     params={
#         "$where": "year = 2020",
#         "$limit": 3
#     }
# )

# print("Status:", response.status_code)
# print(response.text[:1000])

# COMMAND ----------

# Test pagination

# response = requests.get(
#     url,
#     params={
#         "$where": "year = 2020",
#         "$order": "id ASC",
#         "$limit": 1000,
#         "$offset": 0
#     }
# )

# records = list(csv.DictReader(StringIO(response.text)))

# print("Status:", response.status_code)
# print("Records:", len(records))
# print("First ID:", records[0]["id"])

# COMMAND ----------

#count actual csv records
# - Requested records: 1,000
# - Received records: 2,884
# This happened because splitlines() is counting physical CSV lines, not necessarily individual records. The location column can contain line breaks inside quoted CSV fields.

# import csv
# from io import StringIO

# records = list(csv.DictReader(StringIO(response.text)))

# print("Actual records:", len(records))
# print("First record year:", records[0]["year"])

# COMMAND ----------

# ids = [int(record["id"]) for record in records]

# print("First 5 IDs:", ids[:5])
# print("Last 5 IDs:", ids[-5:])
# print("Ascending order:", ids == sorted(ids))
# print("Unique IDs:", len(set(ids)))

# COMMAND ----------

# next 1000 records
# response2 = requests.get(
#     url,
#     params = {
#         "$where":"year = 2020",
#         "$limit":1000,
#         "$offset":1000
#     }
# )

# records2 = list(csv.DictReader(StringIO(response2.text)))


# print("Status:", response2.status_code)
# print("Records received:", len(records2))
# print("First record ID:", records2[0]["id"])

# COMMAND ----------

# verify that the two batches don't overlap.

# ids1 = {record["id"] for record in records}
# ids2 = {record["id"] for record in records2}

# print("Batch 1 unique IDs:", len(ids1))
# print("Batch 2 unique IDs:", len(ids2))
# print("Overlapping IDs:", len(ids1.intersection(ids2)))

# COMMAND ----------

# Test whether notebook can save a file in the volume

# test_path = "/Volumes/chicago_crime_project/bronze/raw_csv/test.csv"

# dbutils.fs.put(
#     test_path,
#     "id,year\n1,2020\n",
#     True
# )

# print("Test file created successfully!")

# dbutils.fs.rm(
#     "/Volumes/chicago_crime_project/bronze/raw_csv/test.csv"
# )

# print("Temporary test file deleted!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CSV downloader

# COMMAND ----------

# YEAR = 2020
# BATCH_SIZE = 20000

# API_URL = "https://data.cityofchicago.org/resource/ijzp-q8t2.csv"
# OUTPUT_PATH = "/Volumes/chicago_crime_project/bronze/raw_csv/crimes_2020.csv"

# print("Year: ", YEAR)
# print("Batch Size:", BATCH_SIZE)
# print("Output path: ", OUTPUT_PATH)

# COMMAND ----------

# TEMP_PATH = "/tmp/crimes_2020.csv"

# with open(TEMP_PATH, "w", encoding="utf-8", newline="") as file:
#     pass

# print("Temporary CSV file created!")

# COMMAND ----------

#Download and write first batch

# import csv
# from io import StringIO

# response = requests.get(
#     API_URL,
#     params={
#         "$where": "year = 2020",
#         "$order": "id ASC",
#         "$limit": BATCH_SIZE,
#         "$offset": 0
#     }
# )

# response.raise_for_status()

# reader = csv.reader(StringIO(response.text))
# rows = list(reader)

# with open(TEMP_PATH, "w", encoding="utf-8", newline="") as file:
#     writer = csv.writer(file)
#     writer.writerows(rows)

# print("Batch downloaded:", len(rows) - 1)
# print("CSV header:", rows[0][:5])
# print("First record ID:", rows[1][0])

# COMMAND ----------

# Append batch 2

# response = requests.get(
#     API_URL,
#     params={
#         "$where": "year = 2020",
#         "$order": "id ASC",
#         "$limit": BATCH_SIZE,
#         "$offset": 1000
#     }
# )

# response.raise_for_status()

# rows = list(csv.reader(StringIO(response.text)))

# with open(TEMP_PATH, "a", encoding="utf-8", newline="") as file:
#     writer = csv.writer(file)
#     writer.writerows(rows[1:])

# print("Batch 2 downloaded:", len(rows) - 1)

# COMMAND ----------

#verify the combined csv

# with open(TEMP_PATH, "r", encoding="utf-8", newline="") as file:
#     reader = csv.DictReader(file)
#     saved_records = list(reader)

# print("Total records:", len(saved_records))
# print("Unique IDs:", len(set(r["id"] for r in saved_records)))
# print("First ID:", saved_records[0]["id"])
# print("Last ID:", saved_records[-1]["id"])

# COMMAND ----------

# Before automating, check the size of our temporary CSV file.

# import os

# file_size = os.path.getsize(TEMP_PATH)

# print("File size:", round(file_size / 1024, 2), "KB")

# COMMAND ----------

# test the automated loop
# offset = 0
# batch_count = 0
# max_batches = 2

# while batch_count < max_batches:

#     response = requests.get(
#         API_URL,
#         params={
#             "$where": "year = 2020",
#             "$order": "id ASC",
#             "$limit": BATCH_SIZE,
#             "$offset": offset
#         }
#     )

#     response.raise_for_status()

#     rows = list(csv.reader(StringIO(response.text)))

#     if len(rows) <= 1:
#         break

#     with open(TEMP_PATH, "a", encoding="utf-8", newline="") as file:
#         writer = csv.writer(file)
#         writer.writerows(rows[1:])

#     downloaded = len(rows) - 1

#     print(f"Batch {batch_count + 1}: {downloaded} records")

#     offset += downloaded
#     batch_count += 1

# print("Loop completed!")

# COMMAND ----------

# with open(TEMP_PATH, "r", encoding="utf-8", newline="") as file:
#     saved_records = list(csv.DictReader(file))

# ids = [r["id"] for r in saved_records]

# print("Total records:", len(ids))
# print("Unique IDs:", len(set(ids)))
# print("Duplicate records:", len(ids) - len(set(ids)))

# COMMAND ----------

# with open(TEMP_PATH, "w", encoding="utf-8", newline=""):
#     pass

# print("Temporary CSV reset successfully!")

# COMMAND ----------

# offset = 0
# batch_count = 0
# max_batches = 2
# total_downloaded = 0

# while batch_count < max_batches:

#     response = requests.get(
#         API_URL,
#         params={
#             "$where": "year = 2020",
#             "$order": "id ASC",
#             "$limit": BATCH_SIZE,
#             "$offset": offset
#         },
#         timeout=60
#     )

#     response.raise_for_status()

#     rows = list(csv.reader(StringIO(response.text)))

#     if len(rows) <= 1:
#         break

#     with open(TEMP_PATH, "a", encoding="utf-8", newline="") as file:
#         writer = csv.writer(file)

#         # Write header only for the first batch
#         if batch_count == 0:
#             writer.writerow(rows[0])

#         writer.writerows(rows[1:])

#     downloaded = len(rows) - 1
#     total_downloaded += downloaded

#     print(f"Batch {batch_count + 1}: {downloaded} records")

#     offset += downloaded
#     batch_count += 1

# print("Total downloaded:", total_downloaded)

# COMMAND ----------

# with open(TEMP_PATH, "r", encoding="utf-8", newline="") as file:
#     saved_records = list(csv.DictReader(file))

# ids = [r["id"] for r in saved_records]

# print("Total records:", len(saved_records))
# print("Unique IDs:", len(set(ids)))
# print("First ID:", ids[0])
# print("Last ID:", ids[-1])

# COMMAND ----------

# Start with a clean file
# with open(TEMP_PATH, "w", encoding="utf-8", newline=""):
#     pass

# offset = 0
# total_downloaded = 0
# batch_number = 0

# while True:

#     response = requests.get(
#         API_URL,
#         params={
#             "$where": "year = 2020",
#             "$order": "id ASC",
#             "$limit": BATCH_SIZE,
#             "$offset": offset
#         },
#         timeout=60
#     )

#     response.raise_for_status()

#     rows = list(csv.reader(StringIO(response.text)))

#     if len(rows) <= 1:
#         break

#     with open(TEMP_PATH, "a", encoding="utf-8", newline="") as file:
#         writer = csv.writer(file)

#         if batch_number == 0:
#             writer.writerow(rows[0])

#         writer.writerows(rows[1:])

#     downloaded = len(rows) - 1

#     total_downloaded += downloaded
#     offset += downloaded
#     batch_number += 1

#     print(f"Batch {batch_number}: {downloaded} records")

# print("Download completed!")
# print("Total records:", total_downloaded)

# COMMAND ----------

#Before saving it to Bronze, validate the CSV. (check for duplicates and year != 2020)

# with open(TEMP_PATH, "r", encoding="utf-8", newline="") as file:
#     saved_records = list(csv.DictReader(file))

# ids = [r["id"] for r in saved_records]

# print("Total records:", len(saved_records))
# print("Unique IDs:", len(set(ids)))
# print("Duplicate IDs:", len(ids) - len(set(ids)))
# print("Incorrect year:", sum(r["year"] != "2020" for r in saved_records))

# COMMAND ----------

# Save the CSV in Bronze

# with open(TEMP_PATH, "rb") as source:
#     with open(OUTPUT_PATH, "wb") as destination:
#         destination.write(source.read())

# print("2020 CSV saved successfully!")


# display(
#     dbutils.fs.ls(
#         "/Volumes/chicago_crime_project/bronze/raw_csv/"
#     )
# )

# COMMAND ----------

# df_check = spark.read.option("header", True).csv(OUTPUT_PATH)

# print("Records in Bronze:", df_check.count())
# print("Columns:", len(df_check.columns))
# print("Year values:", df_check.select("year").distinct().collect())

# COMMAND ----------

# read CSV with multiline support

# df_check = (
#     spark.read
#     .option("header", True)
#     .option("multiLine", True)
#     .option("quote", '"')
#     .option("escape", '"')
#     .csv(OUTPUT_PATH)
# )

# print("Records in Bronze:", df_check.count())
# print("Columns:", len(df_check.columns))
# print("Year values:", df_check.select("year").distinct().collect())

# COMMAND ----------

# download data for years 2021 - 2026.

def download_year(year, batch_size=2000):

    print(f"Starting download for year: {year}")
    print(f"Batch size: {batch_size}")

    output_path = (
    f"/Volumes/chicago_crime_project/bronze/raw_csv/crimes_{year}.csv"
    )

    print("Output path:", output_path)

    offset = 0
    total_downloaded = 0
    batch_number = 0

    print("Initializing download...")

    temp_path = f"/tmp/crimes_{year}.csv"

    with open(temp_path, "w", encoding="utf-8", newline=""):
        pass

    print("Temporary file created:", temp_path)

    while True:

        response = requests.get(
            API_URL,
            params={
                "$where": f"year = {year}",
                "$order": "id ASC",
                "$limit": batch_size,
                "$offset": offset
            },
            timeout=180
        )

        response.raise_for_status()

        rows = list(csv.reader(StringIO(response.text)))

        if len(rows) <= 1:
            break

        with open(temp_path, "a", encoding="utf-8", newline="") as file:

            writer = csv.writer(file)

            if batch_number == 0:
                writer.writerow(rows[0])

            writer.writerows(rows[1:])

        downloaded = len(rows) - 1

        total_downloaded += downloaded
        offset += downloaded
        batch_number += 1

        print(f"Batch {batch_number}: {downloaded} records")
    
    # copy csv into bronze
    with open(temp_path, "rb") as source:
        with open(output_path, "wb") as destination:
            destination.write(source.read())

    print("Download completed!")
    print("Total records:", total_downloaded)
    print("Saved to:", output_path)

# COMMAND ----------

download_year(2020)
download_year(2021)
download_year(2022)
download_year(2023)
download_year(2024)
download_year(2025)
download_year(2026)

# COMMAND ----------

display(
    dbutils.fs.ls(
        "/Volumes/chicago_crime_project/bronze/raw_csv"
    )
)

# COMMAND ----------

# Before moving to Silver, let's check record counts and year values for every file

base_path = "/Volumes/chicago_crime_project/bronze/raw_csv/"

for year in range(2020, 2027):

    path = f"{base_path}crimes_{year}.csv"

    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .csv(path)
    )

    print(
        f"Year: {year} | "
        f"Records: {df.count()} | "
        f"Columns: {len(df.columns)}"
    )

# COMMAND ----------

