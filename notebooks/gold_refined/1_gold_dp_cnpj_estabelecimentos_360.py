# Databricks notebook source
# COMMAND ----------
"""
Produto 1 (Camada Gold Refined): Visão Cadastral 360 (`gold_dp_cnpj_estabelecimentos_360`)
Integrado ao Motor A.L.I.C.E. (`alice_runtime_engine.py` + `soda-core-spark-df==3.3.2`).

Adequações aplicadas conforme a Monografia A.L.I.C.E. (Seções 3.4.2, 3.4.3, 4.2, Quadro 5 e Quadro 6):
- Correção do NameError (`df_gold_360` vs `df_gold_estabelecimentos`).
- Correção do nome completo da tabela no Unity Catalog (`{SCHEMA_GOLD}.gold_dp_cnpj_estabelecimentos_360`).
- Padronização do atributo `fl_simples_nacional` (boolean) conforme Quadros 5 e 6 da monografia.
- Remoção do filtro silencioso de nulos antes da validação, permitindo que o Circuit-Breaker do
  motor A.L.I.C.E. intercepte registros com `nr_cnpj` nulo e bloqueie a carga com Exit Code 1.
"""

import os
import sys
from pyspark.sql import functions as F

# Garante que o diretório `notebooks/` esteja no sys.path para importar o motor A.L.I.C.E.
for candidate_dir in [os.path.abspath(".."), os.path.abspath("."), "/Workspace/Repos/alice"]:
    if os.path.isdir(candidate_dir) and candidate_dir not in sys.path:
        sys.path.insert(0, candidate_dir)

from alice_runtime_engine import write_certified_gold_table

dbutils.widgets.dropdown("env", "homolog", ["dev", "homolog", "prod"], "Ambiente Alvo")
ENV = dbutils.widgets.get("env")

SCHEMA_SILVER = f"workspace.{ENV}_silver"
SCHEMA_GOLD = f"workspace.{ENV}_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_GOLD}")

print(f"=== [GOLD] PRODUTO 1: ESTABELECIMENTOS 360 [{ENV.upper()}] ===")

df_est = spark.table(f"{SCHEMA_SILVER}.silver_estabelecimentos")
df_emp = spark.table(f"{SCHEMA_SILVER}.silver_empresas")
df_smp = spark.table(f"{SCHEMA_SILVER}.silver_simples_nacional")
df_mun = spark.table(f"{SCHEMA_SILVER}.silver_dominio_municipios")
df_nat = spark.table(f"{SCHEMA_SILVER}.silver_dominio_naturezas_juridicas")
df_cna = spark.table(f"{SCHEMA_SILVER}.silver_dominio_cnaes")

df_gold_360 = (
    df_est.alias("est")
    .join(df_emp.alias("emp"), "nr_cnpj_basico", "inner")
    .join(df_smp.alias("smp"), "nr_cnpj_basico", "left")
    .join(df_mun.alias("mun"), F.col("est.cd_municipio") == F.col("mun.cd_municipio"), "left")
    .join(df_nat.alias("nat"), F.col("emp.cd_natureza_juridica") == F.col("nat.cd_natureza_juridica"), "left")
    .join(df_cna.alias("cna"), F.col("est.cd_cnae_fiscal_principal") == F.col("cna.cd_cnae"), "left")
    .select(
        F.col("est.nr_cnpj_completo").alias("nr_cnpj"),
        F.col("est.nr_cnpj_basico"),
        F.col("emp.nm_razao_social"),
        F.col("est.nm_fantasia"),
        F.when(F.col("est.cd_identificador_matriz_filial") == 1, "MATRIZ")
        .otherwise("FILIAL")
        .alias("tp_estabelecimento"),
        F.when(F.col("est.cd_situacao_cadastral") == "02", "ATIVA")
        .otherwise("INATIVA")
        .alias("ds_situacao_cadastral"),
        F.col("est.dt_inicio_atividade"),
        F.col("emp.vl_capital_social").cast("decimal(18,2)").alias("vl_capital_social"),
        F.col("nat.ds_natureza_juridica"),
        F.when(F.col("smp.fl_opcao_simples") == "S", True)
        .otherwise(False)
        .alias("fl_simples_nacional"),
        F.when(F.col("smp.fl_opcao_mei") == "S", True)
        .otherwise(False)
        .alias("fl_mei_ativo"),
        F.col("est.sg_uf"),
        F.col("mun.ds_municipio").alias("nm_municipio"),
        F.current_timestamp().alias("dt_carga_gold"),
    )
)

# Resolve o caminho do contrato YAML no repositório
CONTRACT_PATH = os.path.abspath(
    os.path.join("..", "..", "contracts", "gold_dp_cnpj_estabelecimentos_360.yaml")
)
if not os.path.exists(CONTRACT_PATH):
    CONTRACT_PATH = "contracts/gold_dp_cnpj_estabelecimentos_360.yaml"

# Executa o Quality Gate em memória (Frente 2 - soda-core-spark-df==3.3.2) e persiste se aprovado
write_certified_gold_table(
    spark=spark,
    df=df_gold_360,
    target_table_fqn=f"{SCHEMA_GOLD}.gold_dp_cnpj_estabelecimentos_360",
    contract_path=CONTRACT_PATH,
    environment=ENV,
    partition_by=["sg_uf"],
    audit_table_fqn=f"{SCHEMA_GOLD}.alice_observability_audit_log",
)

print(f"-> {SCHEMA_GOLD}.gold_dp_cnpj_estabelecimentos_360 certificada e criada com sucesso.")
