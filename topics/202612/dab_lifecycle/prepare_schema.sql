-- Databricks notebook source
SELECT :target_schema AS requested_schema

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:target_schema)

-- COMMAND ----------

DESCRIBE SCHEMA IDENTIFIER(:target_schema)
