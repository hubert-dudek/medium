# Databricks notebook source
dbutils.widgets.text("param", "hello", "Test Widget")
print(dbutils.widgets.get("param"))