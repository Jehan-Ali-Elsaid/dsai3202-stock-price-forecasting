# Databricks notebook source
# MAGIC %md
# MAGIC # Stock workflow — validate
# MAGIC Verify saved candidates and row accounting, save gate.json, then raise on a failing gate. Publication depends on this task succeeding.
# MAGIC Run this notebook through its job task. All tasks must receive the same job-level parameters.

# COMMAND ----------
# MAGIC %run ./00_common

# COMMAND ----------
c = stock_config(dbutils)
RESULT = run_workflow_stage(spark, dbutils, c, "validate")
