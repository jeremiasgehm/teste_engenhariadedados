# Databricks notebook source
# MAGIC %md ## Install and imports

# COMMAND ----------

import unittest

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import date
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DateType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md ## Funções
# MAGIC

# COMMAND ----------

def padronizar_texto(df: DataFrame) -> DataFrame:
    """Padroniza e-mail em minúsculo e nome em maiúsculo sem acentos."""
    acentos = "ÁÀÃÂÄáàãâäÉÈÊËéèêëÍÌÎÏíìîïÓÒÕÔÖóòõôöÚÙÛÜúùûüÇç"
    sem_acentos = "AAAAAaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuCc"
    
    return df \
        .withColumn("email", F.lower(F.col("email"))) \
        .withColumn("nome", F.upper(F.translate(F.col("nome"), acentos, sem_acentos)))

def validar_e_deduplicar(df: DataFrame) -> DataFrame:
    """Aplica as regras de qualidade e deduplicação da camada Silver."""
    regex_email = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
    
    w_matricula = Window.partitionBy("matricula")
    w_ordem = Window.partitionBy("matricula").orderBy(F.col("data_ingestao").desc())

    # Flag de e-mails distintos
    df_flag = df \
        .withColumn("qtd_emails_distintos", F.size(F.collect_set("email").over(w_matricula))) \
        .withColumn("row_num", F.row_number().over(w_ordem))

    # Regras de negócio
    condicao_dedup = (F.col("qtd_emails_distintos") == 1) & (F.col("row_num") == 1)
    condicao_matricula = F.col("matricula").isNotNull() & (F.col("matricula") > 0)
    condicao_nome = F.col("nome").isNotNull()
    condicao_email = F.col("email").isNotNull() & F.col("email").rlike(regex_email)
    condicao_data = F.col("data_contratacao").isNotNull() & (F.col("data_contratacao") <= F.current_date())
    condicao_cargo = F.col("cargo").isNotNull()
    condicao_faltas = F.col("qtde_faltas").isNotNull() & (F.col("qtde_faltas") >= 0)

    return df_flag.filter(
        condicao_dedup & condicao_matricula & condicao_nome & 
        condicao_email & condicao_data & condicao_cargo & condicao_faltas
    ).drop("qtd_emails_distintos", "row_num")

# COMMAND ----------

# MAGIC %md ## Dataframe para o teste

# COMMAND ----------

dados_teste = [
    # padrão
    (
        10,
        "João da Silva",
        "JOAO.SILVA@EMAIL.COM",
        date(2022, 5, 10),
        "Analista",
        0,
        "2026-08-01 10:00:00",
    ),
    # matrícula Inválida (<= 0 ou Null)
    (
        0,
        "Lucas Santos",
        "lucas@email.com",
        date(2021, 3, 15),
        "Desenvolvedor",
        1,
        "2026-08-01 10:00:00",
    ),
    (
        None,
        "Maria Lima",
        "maria@email.com",
        date(2020, 1, 10),
        "Gerente",
        0,
        "2026-08-01 10:00:00",
    ),
    # emails DIFERENTES para a MESMA Matrícula (Matrícula 100) -> Rejeita Ambos
    (
        100,
        "Carlos Eduardo",
        "carlos.a@email.com",
        date(2019, 8, 20),
        "Coordenador",
        2,
        "2026-08-01 10:00:00",
    ),
    (
        100,
        "Carlos Eduardo",
        "carlos.b@email.com",
        date(2019, 8, 20),
        "Coordenador",
        2,
        "2026-08-01 11:00:00",
    ),
    # emails IGUAIS para a MESMA Matrícula (Matrícula 200) -> Mantém apenas o mais recente (12:00:00)
    (
        200,
        "Ana Paula",
        "ana.paula@email.com",
        date(2023, 2, 1),
        "Designer",
        0,
        "2026-08-01 10:00:00",
    ),
    (
        200,
        "Ana Paula",
        "ana.paula@email.com",
        date(2023, 2, 1),
        "Designer",
        0,
        "2026-08-01 12:00:00",
    ),
    # Data de contratação futura
    (
        300,
        "Roberto Dias",
        "roberto@email.com",
        date(2030, 1, 1),
        "Analista",
        0,
        "2026-08-01 10:00:00",
    ),
    # Qtd de faltas negativa
    (
        400,
        "Fernanda Souza",
        "fernanda@email.com",
        date(2021, 6, 1),
        "Especialista",
        -3,
        "2026-08-01 10:00:00",
    ),
]

colunas = [
    "matricula",
    "nome",
    "email",
    "data_contratacao",
    "cargo",
    "qtde_faltas",
    "data_ingestao",
]

df_mock_input = spark.createDataFrame(dados_teste, colunas)

display(df_mock_input)

# COMMAND ----------

class TestPipelineComMockDataFrame(unittest.TestCase):

    def test_pipeline_completo_com_dados_mock(self):
        """Busca o df_mock_input da celula 1 e aplica as regras de padronizacao e qualidade."""

        df_input = df_mock_input

        df_padronizado = padronizar_texto(df_input)

        df_validos = validar_e_deduplicar(df_padronizado)

        resultados = {row["matricula"]: row for row in df_validos.collect()}

        # --- ASSERTIONS ---

        self.assertEqual(len(resultados), 2)
        self.assertIn(10, resultados)
        self.assertEqual(resultados[10]["nome"], "JOAO DA SILVA")
        self.assertEqual(resultados[10]["email"], "joao.silva@email.com")
        self.assertIn(200, resultados)
        self.assertEqual(resultados[200]["data_ingestao"], "2026-08-01 12:00:00")
        self.assertNotIn(100, resultados)
        self.assertNotIn(0, resultados)
        self.assertNotIn(300, resultados)
        self.assertNotIn(400, resultados)

# COMMAND ----------

suite = unittest.TestLoader().loadTestsFromTestCase(TestPipelineDatabricks)
runner = unittest.TextTestRunner(verbosity=2)
result = runner.run(suite)

if not result.wasSuccessful():
    raise Exception("Uma ou mais verificações de teste falharam!")