# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze — Ingestão com Auto Loader
# MAGIC Lê arquivos novos de um diretório e salva na tabela Delta sem transformações.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ATMOS
# MAGIC   MANAGED LOCATION 'abfss://atmos-landing-dev-001@safatmosdevwestus2001.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS ATMOS.BRONZE;
# MAGIC
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS ATMOS.BRONZE.LANDING
# MAGIC   LOCATION 'abfss://atmos-landing-dev-001@safatmosdevwestus2001.dfs.core.windows.net/landing'

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Leitura com Auto Loader
# MAGIC O Auto Loader monitora o diretório e processa apenas arquivos novos.
# MAGIC Arquivos já processados ficam registrados no checkpoint — sem duplicatas em re-runs.

# COMMAND ----------

# Criação de widgets para parametrização do pipeline
dbutils.widgets.text("source_system",       "", "Sistema de origem (ex: inmet)")
dbutils.widgets.text("source_path",         "", "Diretório com os arquivos de entrada")
dbutils.widgets.text("file_format",         "", "Formato: csv | json | parquet")
dbutils.widgets.text("target_table",        "", "Tabela de destino (ex: atmos.bronze.inmet_raw)")
dbutils.widgets.text("ingestion_date",      "", "Data de ingestão (YYYY-MM-DD)")
dbutils.widgets.text("schema_location",     "", "Caminho para o Auto Loader salvar o schema")
dbutils.widgets.text("checkpoint_location", "", "Caminho para o checkpoint do Auto Loader")
dbutils.widgets.text("allow_empty",         "false", "true = não falha se não houver arquivo novo (ex: inmet)")

# Recuperação dos valores informados nos widgets
source_system       = dbutils.widgets.get("source_system")
source_path         = dbutils.widgets.get("source_path")
file_format         = dbutils.widgets.get("file_format")
target_table        = dbutils.widgets.get("target_table")
ingestion_date      = dbutils.widgets.get("ingestion_date")
schema_location     = dbutils.widgets.get("schema_location")
checkpoint_location = dbutils.widgets.get("checkpoint_location")
allow_empty         = dbutils.widgets.get("allow_empty").lower() == "true"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Metadados de rastreabilidade
# MAGIC Bronze não transforma dados — só adiciona colunas de controle.

# COMMAND ----------

# Leitura de dados em streaming utilizando Auto Loader (cloudFiles)
df_raw = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format",           file_format)
    .option("cloudFiles.schemaLocation",   schema_location)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("header",    "true")   # CSV: lê a primeira linha como cabeçalho
    .option("multiLine", "true")   # JSON: lê documentos de múltiplas linhas
    .load(source_path)
)

# COMMAND ----------

# Enriquecimento da camada Bronze com metadados de ingestão
df_bronze = (
    df_raw
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_system",       F.lit(source_system))
    .withColumn("file_name",           F.col("_metadata.file_path"))
    .withColumn("ingestion_date",      F.to_date(F.lit(ingestion_date)))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Escrita na tabela Delta
# MAGIC `availableNow=True` processa tudo que está pendente e encerra (modo batch).
# MAGIC `mergeSchema=true` permite que novas colunas sejam incorporadas automaticamente.

# COMMAND ----------

# Escrita dos dados na camada Bronze em formato Delta (streaming)
(
    df_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location)
    .option("mergeSchema",        "true")
    .partitionBy("ingestion_date")
    .trigger(availableNow=True)
    .toTable(target_table)
    .awaitTermination()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Validação

# COMMAND ----------

# Validação da carga: verifica se houve ingestão de registros na tabela de destino
count = (
    spark.table(target_table)
    .filter(F.col("ingestion_date") == ingestion_date)
    .count()
)

# Fontes de carga histórica (ex: INMET) não recebem arquivo novo todo dia:
# com allow_empty=true a tarefa termina com sucesso em vez de falhar.
if count == 0 and allow_empty:
    dbutils.notebook.exit(f"Sem arquivos novos para {target_table} em {ingestion_date} — nada a fazer.")

assert count > 0, f"Nenhum registro gravado em {target_table} para {ingestion_date}."
print(f"OK — {count} registros em {target_table} | {ingestion_date}")