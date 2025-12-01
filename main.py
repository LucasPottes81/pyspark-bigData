# Criando uma sparkSession

from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, col, sum as spark_sum



spark = SparkSession.builder.appName('ComparativoGastosRecife').getOrCreate()
# Caminho do arquivo
path_fev = "/content/fevereiro.csv"

# Lê o CSV com delimitador ';'
df_fev_raw = (
    spark.read
    .option("header", True)
    .option("encoding", "utf-8")
    .option("sep", ";")
    .csv(path_fev)
)

# Limpa os nomes das colunas
df_fev_raw = df_fev_raw.toDF(*[c.strip().replace(' ', '_').replace('.', '') for c in df_fev_raw.columns])

# Mostra os nomes reais das colunas
print("=== Nomes das colunas ===")
print(df_fev_raw.columns)
print(f"Total de colunas: {len(df_fev_raw.columns)}")

# Seleciona de forma segura (só até o máximo que existir)
max_colunas = len(df_fev_raw.columns)
colunas_desejadas = [df_fev_raw.columns[i] for i in range(1, min(7, max_colunas))]

# Cria o novo DataFrame
df_fev_filtrado = df_fev_raw.select([col(c) for c in colunas_desejadas])

print("=== COLUNAS SELECIONADAS ===")
df_fev_filtrado.show(10, truncate=False)

from pyspark.sql import Row
from pyspark.sql.types import StringType, StructType, StructField

# 🔹 Lê o CSV bruto de julho (sem header)
df_jul_raw = (
    spark.read
    .option("header", "false")
    .option("delimiter", ";")
    .csv("/content/julho.csv")
)

print("=== Nomes das colunas originais ===")
print(df_jul_raw.columns)

# 🔹 Coleta a primeira linha (que contém os nomes das colunas reais)
primeira_linha = df_jul_raw.first()

# 🔹 Cria uma lista de novos nomes de colunas (limpos)
novos_nomes_colunas = [
    (c if c else f"col_{i}")  # se for None, dá um nome padrão
    .strip()
    .replace(' ', '_')
    .replace('.', '')
    .replace('/', '_')
    for i, c in enumerate(primeira_linha)
]

# 🔹 Remove a primeira linha do DataFrame (pra não virar dado duplicado)
rdd_sem_header = df_jul_raw.rdd.zipWithIndex().filter(lambda x: x[1] > 0).map(lambda x: x[0])

# 🔹 Define um schema com todas as colunas como StringType
schema = StructType([StructField(name, StringType(), True) for name in df_jul_raw.columns])

# 🔹 Recria o DataFrame sem a primeira linha
df_jul_sem_header = spark.createDataFrame(rdd_sem_header, schema=schema)

# 🔹 Renomeia as colunas com os nomes da primeira linha
df_jul_renomeado = df_jul_sem_header.toDF(*novos_nomes_colunas)

# 🔹 Exibe os novos nomes das colunas
print("=== NOVOS NOMES DE COLUNAS ===")
print(df_jul_renomeado.columns)

# 🔹 Seleciona as colunas B–G (2ª a 7ª)
colunas_jul = df_jul_renomeado.columns[1:7]
df_jul_filtrado = df_jul_renomeado.select(*colunas_jul)

# 🔹 Exibe o resultado final com nomes corretos
print("\n=== COLUNAS SELECIONADAS ===")
df_jul_filtrado.show(3, truncate=False)

# =============================
# 📊 Gráfico de Pizza — Fevereiro
# =============================
import pandas as pd
import plotly.express as px

# Caminho do arquivo CSV de fevereiro
df_fev = pd.read_csv("/content/fevereiro.csv", sep=';')

# Limpa os nomes das colunas do DataFrame Pandas para padronizá-los
df_fev.columns = [c.strip().replace(' ', '_').replace('.', '').replace('/', '_') for c in df_fev.columns]

# Mantém apenas as colunas desejadas (agora que os nomes estão limpos)
colunas_fev = [
    "VEÍCULO__TERCEIRIZADO", # Corrigido para corresponder ao nome após limpeza
    "CAMPANHA",
    "LIQUIDAÇÃO_Nº",
    "VALOR_DA_LIQUIDAÇÃO", # Corrigido para o nome real da coluna de valor em fevereiro
    "DATA_DO_EMPENHO",
    "DATA_LIQUIDAÇÃO"
]
df_fev = df_fev[colunas_fev]

# Limpa o valor monetário
df_fev["VALOR_DA_LIQUIDAÇÃO"] = (
    df_fev["VALOR_DA_LIQUIDAÇÃO"]
    .replace(r"[R$\s\.]", "", regex=True)
    .replace(",", ".", regex=True)
    .astype(float)
)

# Agrupa os dados
df_fev_group = (
    df_fev.groupby("VEÍCULO__TERCEIRIZADO")["VALOR_DA_LIQUIDAÇÃO"]
    .sum()
    .reset_index()
    .sort_values(by="VALOR_DA_LIQUIDAÇÃO", ascending=False)
)

# Gera o gráfico de pizza
fig_fev = px.pie(
    df_fev_group,
    names="VEÍCULO__TERCEIRIZADO",
    values="VALOR_DA_LIQUIDAÇÃO",
    title="Distribuição de Gastos — Fevereiro",
    hole=0.4
)

# Exibe o gráfico
fig_fev.show()

# =============================
# 📊 Gráfico de Pizza — Julho
# =============================
import pandas as pd
import plotly.express as px

# Caminho do arquivo CSV de julho
# Adiciona o delimitador para que o pandas leia o arquivo corretamente
df_jul = pd.read_csv("/content/julho.csv", sep=';')

# Limpa os nomes das colunas do DataFrame Pandas para padronizá-los
df_jul.columns = [c.strip().replace(' ', '_').replace('.', '').replace('/', '_') for c in df_jul.columns]

# Mantém apenas as colunas desejadas (agora que os nomes estão limpos)
colunas_jul = [
    "VEÍCULO__TERCEIRIZADO",
    "CAMPANHA",
    "LIQUIDAÇÃO_Nº",
    "VALOR_DO_EMPENHO",
    "DATA_DO_EMPENHO",
    "DATA_LIQUIDAÇÃO"
]
df_jul = df_jul[colunas_jul]

# Limpa o valor monetário
df_jul["VALOR_DO_EMPENHO"] = (
    df_jul["VALOR_DO_EMPENHO"]
    .replace(r"[R$\s\.]", "", regex=True)
    .replace(",", ".", regex=True)
    .astype(float)
)

# Agrupa os dados
df_jul_group = (
    df_jul.groupby("VEÍCULO__TERCEIRIZADO")["VALOR_DO_EMPENHO"]
    .sum()
    .reset_index()
    .sort_values(by="VALOR_DO_EMPENHO", ascending=False)
)

# Gera o gráfico de pizza
fig_jul = px.pie(
    df_jul_group,
    names="VEÍCULO__TERCEIRIZADO",
    values="VALOR_DO_EMPENHO",
    title="Distribuição de Gastos — Julho",
    hole=0.4
)

# Exibe o gráfico
fig_jul.show()
