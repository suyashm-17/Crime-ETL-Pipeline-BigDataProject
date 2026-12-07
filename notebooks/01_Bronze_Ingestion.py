# Databricks notebook source
# imports and configurations

import requests
import csv
from io import StringIO

API_URL = "https://data.cityofchicago.org/resource/ijzp-q8t2.csv"
# API_URL = "https://data.cityofchicago.org/api/v3/views/ijzp-q8t2/query.csv"
BRONZE_PATH = "/Volumes/chicago_crime_project/bronze/raw_csv/"

BATCH_SIZE = 2000

# COMMAND ----------


# Download yearly data using SODA2 API

def download_year(year, batch_size=20000):

    print(f"Starting download for year: {year}")
    print(f"Batch size: {batch_size}")

    output_path = (
        f"/Volumes/chicago_crime_project/bronze/raw_csv/crimes_{year}.csv"
    )

    print("Output path:", output_path)

    offset = 0
    total_downloaded = 0
    batch_number = 0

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

    # Copy completed file to a temporary Bronze destination
    temp_output_path = output_path + ".tmp"

    dbutils.fs.cp(
        f"file:{temp_path}",
        temp_output_path,
        True
    )

    # Replace final Bronze file after successful copy
    dbutils.fs.mv(
        temp_output_path,
        output_path,
        True
    )

    print("Download completed!")
    print("Total records:", total_downloaded)
    print("Saved to:", output_path)

    return total_downloaded


# COMMAND ----------

# # Download function


# def download_year(year, batch_size=1000):

#     print(f"Starting download for {year}")

#     temp_file = f"/tmp/crimes_{year}.csv"
#     page_number = 1
#     total_records = 0

#     with open(temp_file, "w", newline="", encoding="utf-8") as file:

#         writer = csv.writer(file)

#         while True:

#             response = requests.post(
#                 SODA3_URL,
#                 headers={
#                     "X-App-Token": APP_TOKEN,
#                     "Accept": "text/csv"
#                 },
#                 json={
#                     "query": f"""
#                         SELECT *
#                         WHERE year = {year}
#                         ORDER BY id ASC
#                     """,
#                     "page": {
#                         "pageNumber": page_number,
#                         "pageSize": batch_size
#                     },
#                     "includeSynthetic": False,
#                     "includeSystem": False
#                 },
#                 timeout=180
#             )

#             response.raise_for_status()

#             rows = list(csv.reader(StringIO(response.text)))

#             # Stop when no records are returned
#             if len(rows) <= 1:
#                 break

#             # Write header only for the first page
#             if page_number == 1:
#                 writer.writerow(rows[0])

#             # Write records
#             writer.writerows(rows[1:])

#             records = len(rows) - 1
#             total_records += records

#             print(
#                 f"Page {page_number}: {records} records | "
#                 f"Total: {total_records}"
#             )

#             # Last page reached
#             if records < batch_size:
#                 break

#             page_number += 1

#     # Copy completed CSV to Bronze Volume
#     destination = f"{BRONZE_PATH}crimes_{year}.csv"

#     dbutils.fs.cp(
#         f"file:{temp_file}",
#         destination,
#         True
#     )

#     print(f"Completed {year}: {total_records} records")

#     return total_records


# COMMAND ----------

# download all years
# for year in range(2020, 2027):
#     download_year(year, BATCH_SIZE)

# COMMAND ----------

# download all years

from datetime import datetime

START_YEAR = 2020
CURRENT_YEAR = datetime.now().year

for year in range(START_YEAR, CURRENT_YEAR + 1):
    download_year(year, BATCH_SIZE)

# COMMAND ----------

# Verify Bronze files
display(
    dbutils.fs.ls(BRONZE_PATH)
)