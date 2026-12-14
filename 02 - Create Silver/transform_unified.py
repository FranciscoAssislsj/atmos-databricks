# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ATMOS
# MAGIC   MANAGED LOCATION 'abfss://atmos-landing-dev-001@safatmosdevwestus2001.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA   IF NOT EXISTS ATMOS.SILVER;

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("ingestion_date", "", "Data de processamento (YYYY-MM-DD)")
ingestion_date = dbutils.widgets.get("ingestion_date")

# COMMAND ----------

df_inmet = (
    spark.table("atmos.silver.climate_inmet")
    .filter(F.col("data_ingestao") == ingestion_date)
)

df_visual_crossing = (
    spark.table("atmos.silver.climate_visual_crossing")
    .filter(F.col("data_ingestao") == ingestion_date)
)

# COMMAND ----------

# Padroniza a Visual Crossing no padrão do INMET:
# a VC traz a estação do aeroporto ("SBJP") e a cidade como "Joaopessoa"
eh_joao_pessoa = F.lower(F.col("cidade")) == "joaopessoa"

df_visual_crossing = (
    df_visual_crossing
    .withColumn("id_estacao", F.when(eh_joao_pessoa, F.lit("A320")).otherwise(F.col("id_estacao")))
    .withColumn("cidade",     F.when(eh_joao_pessoa, F.lit("JOAO PESSOA")).otherwise(F.col("cidade")))
)

# COMMAND ----------

df_unified = df_inmet.unionByName(df_visual_crossing)

# COMMAND ----------

(
    df_unified.write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"data_ingestao = '{ingestion_date}'")
    .partitionBy("data_ingestao")
    .saveAsTable("atmos.silver.climate_unified")
)

# COMMAND ----------

count = (
    spark.table("atmos.silver.climate_unified")
    .filter(F.col("data_ingestao") == ingestion_date)
    .count()
)

assert count > 0, f"Nenhum registro gravado em silver.climate_unified para data_ingestao={ingestion_date}."
print(f"OK — {count} registros em silver.climate_unified | data_ingestao={ingestion_date}")