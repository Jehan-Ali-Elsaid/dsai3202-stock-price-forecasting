# Databricks notebook source
# MAGIC %md
# MAGIC # Inspect a saved stock workflow run
# MAGIC This notebook is read-only and is not a job task.
# MAGIC First load the shared definitions. Then set run_id and scenario in the widget bar,
# MAGIC rerun the parameter cell, and finally run the inspection cell.
# MAGIC For a controlled test, also set compare_to to its successful full workflow baseline.
# MAGIC Inspection of a failed test compares complete baseline Silver and feature rows, which can take minutes.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

for name, default in WORKFLOW_PARAMETERS:
    dbutils.widgets.text(name, default)
print("Set run_id and scenario in the widget bar, then run the next cell.")

# COMMAND ----------

c = stock_config(dbutils)
INSPECTION = inspect_stock_run(spark, dbutils, c)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

