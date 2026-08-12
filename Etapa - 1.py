# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC Teste Técnico — Engenharia de Dados (Spark)
# MAGIC
# MAGIC
# MAGIC Objetivo
# MAGIC O objetivo deste teste é avaliar sua capacidade de construir um pipeline de dados utilizando Apache Spark, aplicando boas práticas de engenharia de dados, incluindo ingestão, transformação, qualidade e organização em camadas.
# MAGIC
# MAGIC Pré-requisitos
# MAGIC Para a realização deste teste, considere os seguintes requisitos:
# MAGIC
# MAGIC     - O código deverá ser desenvolvido utilizando Apache Spark
# MAGIC     - O código deve estar pronto no dia da entrevista para ser discutido com os avaliadores
# MAGIC     - A linguagem de programação a ser utilizada pode ser Python (PySpark) ou Scala
# MAGIC     - É obrigatório entregar pelo menos 1 teste unitário, validando:
# MAGIC         A ingestão dos dados (leitura e/ou transformação inicial da camada Bronze)
# MAGIC         Utilizando a massa de dados fornecida
# MAGIC     - Você deve ser capaz de executar os testes unitários no dia da apresentação
# MAGIC     - Exiba os resultados do teste unitário na tela para que seja possível validar a execução
# MAGIC
# MAGIC Contexto
# MAGIC Você recebeu alguns arquivos CSV contendo dados de funcionários provenientes do sistema de RH da empresa.
# MAGIC Seu desafio é processar esses dados seguindo o conceito de arquitetura em camadas (Medallion Architecture):
# MAGIC
# MAGIC Raw -> Bronze -> Silver
# MAGIC
# MAGIC
# MAGIC Dados de entrada
# MAGIC Os arquivos CSV possuem a seguinte estrutura:
# MAGIC Matricula,Nome,Email,DataContratacao,Cargo,QtdeFaltas
# MAGIC

# COMMAND ----------

# MAGIC %md ## Imports and Installs

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, DateType, IntegerType, StringType, TimestampType
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md ## Ingestion

# COMMAND ----------

df_raw_m1 = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Volumes/organization/raw/stg/massa1.csv")
df_raw_m2 = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Volumes/organization/raw/stg/massa2.csv")
df_raw_m3 = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Volumes/organization/raw/stg/massa3.csv")

# COMMAND ----------

# MAGIC %md ### Verfica as diferenças das origens

# COMMAND ----------

def comparar_schema_dataframes(dfs_dict: dict[str, DataFrame]):
    """Compara colunas, tipagem e contagem de linhas entre os DataFrames."""
    df_names = list(dfs_dict.keys())

    # map schema
    schemas = {
        name: {field.name: field.dataType.simpleString() for field in df.schema}
        for name, df in dfs_dict.items()
    }

    # union
    todas_colunas = sorted(set().union(*[s.keys() for s in schemas.values()]))

    print("=" * 70)
    print("RESUMO GERAL")
    print("=" * 70)
    for name, df in dfs_dict.items():
        total_linhas = f"{df.count():,}".replace(",", ".")
        print(f"- {name}: {len(df.columns)} colunas | {total_linhas} linhas")

    print("\n" + "=" * 70)
    print("COMPARACAO DE COLUNAS E TIPAGENS")
    print("=" * 70)

    colunas_com_divergencia = []

    # tabela formatada
    header = (
        f"{'Status':<10} {'Coluna':<30} "
        + " ".join([f"{name:<15}" for name in df_names])
    )
    print(header)
    print("-" * len(header))

    for col in todas_colunas:
        tipos = [schemas[name].get(col, "AUSENTE") for name in df_names]

        # verify divergencia (se nem todos os tipos forem iguais)
        tem_divergencia = len(set(tipos)) > 1

        if tem_divergencia:
            colunas_com_divergencia.append(col)
            status = "[DIVERG]"
        else:
            status = "[OK]"

        linha_txt = (
            f"{status:<10} {col:<30} "
            + " ".join([f"{tipo:<15}" for tipo in tipos])
        )
        print(linha_txt)

    print("\n" + "=" * 70)
    if colunas_com_divergencia:
        print(
            f"ATENCAO: Foram encontradas {len(colunas_com_divergencia)} colunas com divergencias de tipo ou ausencia."
        )
    else:
        print("SUCESSO: Todos os DataFrames possuem exatamente a mesma estrutura!")
    print("=" * 70)

# COMMAND ----------

comparar_schema_dataframes(
    {"massa1": df_raw_m1, "massa2": df_raw_m2, "massa3": df_raw_m3}
)

# COMMAND ----------

# MAGIC %md 
# MAGIC ## Padronização e Normalização

# COMMAND ----------

MAPEAMENTO_COLUNAS = {
    "Matricula": "matricula",
    "Nome": "nome",
    "Email": "email",
    "DataContratacao": "data_contratacao",
    "Cargo": "cargo",
    "QtdeFaltas": "qtde_faltas",
}

TIPAGEM_COLUNAS = {
    "matricula": IntegerType(),
    "nome": StringType(),
    "email": StringType(),
    "data_contratacao": DateType(),
    "cargo": StringType(),
    "qtde_faltas": IntegerType(),
}

# COMMAND ----------

def padronizar_dataframe(
    df: DataFrame,
    de_para_nomes: dict[str, str],
    de_para_tipos: dict[str, any],
) -> DataFrame:
    """
    Filtra, renomeia e aplica a tipagem correta nas colunas
    """
    expressoes_selecao = []

    for col_original, col_destino in de_para_nomes.items():
        if col_original in df.columns:
            tipo_destino = de_para_tipos[col_destino]

            if isinstance(tipo_destino, DateType):
                exp = F.coalesce(
                    F.try_to_date(F.col(col_original), F.lit("yyyy/MM/dd")),
                    F.try_to_date(F.col(col_original), F.lit("dd/MM/yyyy")),
                    F.try_to_date(F.col(col_original), F.lit("yyyy-MM-dd")),
                ).alias(col_destino)
            else:
                exp = F.col(col_original).cast(tipo_destino).alias(col_destino)

            expressoes_selecao.append(exp)

    return df.select(*expressoes_selecao)

# COMMAND ----------

df_1 = padronizar_dataframe(df_raw_m1, MAPEAMENTO_COLUNAS, TIPAGEM_COLUNAS)
df_2 = padronizar_dataframe(df_raw_m2, MAPEAMENTO_COLUNAS, TIPAGEM_COLUNAS)
df_3 = padronizar_dataframe(df_raw_m3, MAPEAMENTO_COLUNAS, TIPAGEM_COLUNAS)

# COMMAND ----------

# MAGIC %md ## Union & Write

# COMMAND ----------

df = df_1.unionByName(df_2).unionByName(df_3)

# COMMAND ----------

df = df.withColumn(
    "data_ingestao", F.current_timestamp().cast(TimestampType())
).withColumn("source", F.lit("RH").cast(StringType()))

# COMMAND ----------

path_bronze = "/Volumes/organization/brz/stg/rh_funcionarios"

(
    df.write.format("parquet")
    .mode("append")
    .partitionBy("data_ingestao")
    .save(path_bronze)
)

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable("organization.brz.rh_funcionarios")