# Databricks notebook source
# MAGIC %md
# MAGIC # Stock workflow — publish
# MAGIC Require a matching passing gate, save versioned Silver and stock features, compare a replay row by row, then write completion evidence.
# MAGIC Run this notebook through its job task. All tasks must receive the same job-level parameters.

# COMMAND ----------
# MAGIC %run ./00_common

# COMMAND ----------
c = stock_config(dbutils)
RESULT = run_workflow_stage(spark, dbutils, c, "publish")
