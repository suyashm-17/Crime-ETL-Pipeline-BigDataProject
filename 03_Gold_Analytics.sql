-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS chicago_crime_project.gold;

-- COMMAND ----------

CREATE OR REPLACE TABLE chicago_crime_project.gold.yearly_crime_analysis
USING DELTA AS
SELECT
    year,
    COUNT(*) AS total_crimes
FROM chicago_crime_project.silver.crimes_silver
GROUP BY year
ORDER BY year;

-- COMMAND ----------

SELECT *
FROM chicago_crime_project.gold.yearly_crime_analysis
ORDER BY year;

-- COMMAND ----------

-- Crime type analysis
-- Identify the most frequently reported crime types across 2020–2026.

CREATE OR REPLACE TABLE chicago_crime_project.gold.crime_type_analysis
USING DELTA
AS
SELECT
    primary_type,
    COUNT(*) AS total_crimes
FROM chicago_crime_project.silver.crimes_silver
GROUP BY primary_type
ORDER BY total_crimes DESC;

SELECT * FROM chicago_crime_project.gold.crime_type_analysis LIMIT 10;

-- COMMAND ----------

-- Arrest Analysis
-- how many reported incidents resulted in an arrest.

CREATE OR REPLACE TABLE chicago_crime_project.gold.arrest_analysis
USING DELTA AS
SELECT
    COUNT(*) AS total_crimes,
    SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) AS arrested_cases,
    SUM(CASE WHEN arrest = FALSE THEN 1 ELSE 0 END) AS non_arrested_cases,
    ROUND(
        100.0 * SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS arrest_percentage
FROM chicago_crime_project.silver.crimes_silver;

SELECT * FROM chicago_crime_project.gold.arrest_analysis;

-- COMMAND ----------


-- Yearwise arrest analysis

CREATE OR REPLACE TABLE chicago_crime_project.gold.yearwise_arrest_analysis
USING DELTA AS
SELECT year,
COUNT(*) AS total_crimes,
SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) AS arrested_cases,
ROUND(
    100.0 * SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) / COUNT(*),
    2
) AS arrest_percentage
FROM chicago_crime_project.silver.crimes_silver
GROUP BY year
ORDER BY year;

SELECT * FROM chicago_crime_project.gold.yearwise_arrest_analysis;

-- COMMAND ----------

-- District wise crime analysis

CREATE OR REPLACE TABLE chicago_crime_project.gold.district_crime_analysis
USING DELTA AS
SELECT
    district,
    COUNT(*) AS total_crimes,
    SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) AS arrested_case,
    ROUND(
        100.0 * SUM(CASE WHEN arrest = TRUE THEN 1 ELSE 0 END) / COUNT(*), 2
    ) AS arrest_percentage
FROM chicago_crime_project.silver.crimes_silver
WHERE district IS NOT NULL
GROUP BY district
ORDER BY total_crimes DESC;

SELECT * FROM chicago_crime_project.gold.district_crime_analysis LIMIT 10;

-- COMMAND ----------

SHOW TABLES IN chicago_crime_project.gold;

-- COMMAND ----------

