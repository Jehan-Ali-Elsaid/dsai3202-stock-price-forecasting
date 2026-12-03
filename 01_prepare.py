# Databricks notebook source
# MAGIC %md
# MAGIC # Stock workflow — prepare
# MAGIC Retain the exact input, clean stocks into provisional candidates/rejects, and save the handoff and profile. This stage does not approve publication.
# MAGIC Run this notebook through its job task. All tasks must receive the same job-level parameters.

# COMMAND ----------
# MAGIC %run ./00_common

# COMMAND ----------
c = stock_config(dbutils)
RESULT = run_workflow_stage(spark, dbutils, c, "prepare")
