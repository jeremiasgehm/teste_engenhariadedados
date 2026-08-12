# Databricks notebook source
# MAGIC %md ## Imports and Installs

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md ## Leitura parquet
# MAGIC
# MAGIC Opção de ler a tabela delta direto

# COMMAND ----------

path_bronze = "/Volumes/organization/brz/stg/rh_funcionarios"
df_bronze = spark.read.format("parquet").load(path_bronze)

# COMMAND ----------

# MAGIC %md ## Padronização

# COMMAND ----------

acentos = "ÁÀÃÂÄáàãâäÉÈÊËéèêëÍÌÎÏíìîïÓÒÕÔÖóòõôöÚÙÛÜúùûüÇç"
sem_acentos = "AAAAAaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuCc"

df_padronizado = df_bronze.withColumn("email", F.lower(F.col("email"))).withColumn(
    "nome", F.upper(F.translate(F.col("nome"), acentos, sem_acentos))
)

# COMMAND ----------

# MAGIC %md ## Qualidade

# COMMAND ----------

regex_email = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"

# COMMAND ----------

# MAGIC %md ### Tratamento de duplicados

# COMMAND ----------

# w1: qtd total de ocorrências da mesma matricula
w_matricula = Window.partitionBy("matricula")

# w2: qtd de e-mails distintos associados à mesma matricula
w_matricula_email = Window.partitionBy("matricula", "email")

# w3: ordernar e escolher registro valido quando email igual
w_ordem = Window.partitionBy("matricula").orderBy(
    F.col("data_ingestao").desc()
)

df_dedup_flag = (
    df_padronizado.withColumn("qtd_matricula", F.count("*").over(w_matricula))
    .withColumn(
        "qtd_emails_distintos",
        F.size(F.collect_set("email").over(w_matricula)),
    )
    .withColumn("row_num", F.row_number().over(w_ordem))
)

# COMMAND ----------


# validade da matricula / email:
# Se qtd_emails_distintos > 1: emails diferentes para mesma matricula -> AMBOS INVALIDOS
# Se qtd_emails_distintos == 1 e row_num > 1: emails iguais para mesma matricula -> APENAS 1 É VALIDO (row_num == 1)
condicao_dedup_valida = (F.col("qtd_emails_distintos") == 1) & (
    F.col("row_num") == 1
)

condicao_matricula_valida = F.col("matricula").isNotNull() & (
    F.col("matricula") > 0
)
condicao_nome_valido = F.col("nome").isNotNull()
condicao_email_valido = F.col("email").isNotNull() & F.col("email").rlike(
    regex_email
)
condicao_data_valida = (
    F.col("data_contratacao").isNotNull()
    & (F.col("data_contratacao") <= F.current_date())
)
condicao_cargo_valido = F.col("cargo").isNotNull()
condicao_faltas_valida = F.col("qtde_faltas").isNotNull() & (
    F.col("qtde_faltas") >= 0
)

# aplicação flag de validade
df_validado = df_dedup_flag.withColumn(
    "registro_valido",
    condicao_dedup_valida
    & condicao_matricula_valida
    & condicao_nome_valido
    & condicao_email_valido
    & condicao_data_valida
    & condicao_cargo_valido
    & condicao_faltas_valida,
)

# COMMAND ----------

df_validos = df_validado.filter(F.col("registro_valido") == True).drop(
    "qtd_matricula", "qtd_emails_distintos", "row_num", "registro_valido"
)

df_invalidos = df_validado.filter(F.col("registro_valido") == False)

# COMMAND ----------

# MAGIC %md ## Write

# COMMAND ----------

path_silver_validos = "/Volumes/organization/slv/stg/rh_funcionarios"
path_silver_quarentena = "/Volumes/organization/slv/stg/rh_funcionarios_quarentena"

(
    df_validos.write.format("parquet")
    .mode("overwrite")  
    .partitionBy("data_ingestao")
    .save(path_silver_validos)
)

# registros invalidos - auditoria
(
    df_invalidos.write.format("parquet")
    .mode("overwrite")
    .partitionBy("data_ingestao")
    .save(path_silver_quarentena)
)

# COMMAND ----------

df_validos.write.format("delta").mode("overwrite").saveAsTable("organization.slv.rh_funcionarios")
df_invalidos.write.format("delta").mode("overwrite").saveAsTable("organization.slv.rh_funcionarios_quarentena")