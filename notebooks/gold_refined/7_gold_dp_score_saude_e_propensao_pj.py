# Databricks notebook source
# COMMAND ----------
"""
Produto 7 (Camada Gold Refined): Score de Saúde e Propensão PJ (`gold_dp_score_saude_e_propensao_pj`)
Integrado ao Motor A.L.I.C.E. (`alice_runtime_engine.py` + `soda-core-spark-df==3.3.2`).

Calcula os indicadores analíticos de Data Mining (Score de Saúde Operacional, Score de Propensão
a Crédito B2B, Categoria de Risco e Segmento Operacional) sobre a base certificada
`gold_dp_cnpj_estabelecimentos_360` e valida o contrato `gold_dp_score_saude_e_propensao_pj.yaml`
em memória antes da escrita.
"""

import os
import sys
from pyspark.sql import functions as F

for candidate_dir in [os.path.abspath(".."), os.path.abspath("."), "/Workspace/Repos/alice"]:
    if os.path.isdir(candidate_dir) and candidate_dir not in sys.path:
        sys.path.insert(0, candidate_dir)

from alice_runtime_engine import write_certified_gold_table

dbutils.widgets.dropdown("env", "homolog", ["dev", "homolog", "prod"], "Ambiente Alvo")
ENV = dbutils.widgets.get("env")

SCHEMA_GOLD = f"workspace.{ENV}_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_GOLD}")

print(f"=== [GOLD] PRODUTO 7: SCORE DE SAÚDE E PROPENSÃO PJ [{ENV.upper()}] ===")

df_base = spark.table(f"{SCHEMA_GOLD}.gold_dp_cnpj_estabelecimentos_360")

# Cálculo de tempo de atividade em anos para compor o Score de Saúde Operacional [0.0 a 1.0]
idade_anos_expr = F.when(
    F.col("b.dt_inicio_atividade").isNotNull(),
    F.greatest(
        F.lit(0.0),
        F.round(F.datediff(F.current_date(), F.col("b.dt_inicio_atividade")) / 365.25, 2),
    ),
).otherwise(F.lit(0.0))

score_saude_expr = F.round(
    F.when(F.col("b.ds_situacao_cadastral") != "ATIVA", F.lit(0.10))
    .otherwise(
        F.least(
            F.lit(1.0),
            F.lit(0.50)
            + F.least(F.lit(0.30), (idade_anos_expr / F.lit(20.0)) * F.lit(0.30))
            + F.when(F.col("b.vl_capital_social") > 100000, F.lit(0.20))
            .when(F.col("b.vl_capital_social") > 10000, F.lit(0.10))
            .otherwise(F.lit(0.05)),
        )
    ),
    4,
).cast("double")

score_propensao_expr = F.round(
    F.when(F.col("b.ds_situacao_cadastral") != "ATIVA", F.lit(0.05))
    .otherwise(
        F.least(
            F.lit(1.0),
            (score_saude_expr * F.lit(0.75))
            + F.when(F.col("b.tp_estabelecimento") == "MATRIZ", F.lit(0.15)).otherwise(F.lit(0.05))
            + F.when(F.col("b.fl_simples_nacional") == True, F.lit(0.10)).otherwise(F.lit(0.05)),
        )
    ),
    4,
).cast("double")

df_score = (
    df_base.alias("b")
    .select(
        F.col("b.nr_cnpj"),
        F.col("b.nr_cnpj_basico"),
        F.col("b.nm_razao_social"),
        F.when(F.col("b.ds_situacao_cadastral") != "ATIVA", True)
        .otherwise(False)
        .alias("fl_risco_cadastral_elevado"),
        F.when(F.col("b.fl_mei_ativo") == True, "MEI")
        .when(F.col("b.vl_capital_social") > 500000, "CORPORATE")
        .otherwise("PYME")
        .alias("ds_segmento_operacional"),
        score_saude_expr.alias("score_saude_operacional"),
        score_propensao_expr.alias("score_propensao_credito"),
        F.when(score_saude_expr >= 0.70, "BAIXO")
        .when(score_saude_expr >= 0.40, "MEDIO")
        .otherwise("ALTO")
        .alias("categoria_risco"),
        F.col("b.fl_simples_nacional"),
        F.col("b.fl_mei_ativo"),
        F.current_timestamp().alias("dt_carga_gold"),
    )
)

CONTRACT_PATH = os.path.abspath(
    os.path.join("..", "..", "contracts", "gold_dp_score_saude_e_propensao_pj.yaml")
)
if not os.path.exists(CONTRACT_PATH):
    CONTRACT_PATH = "contracts/gold_dp_score_saude_e_propensao_pj.yaml"

write_certified_gold_table(
    spark=spark,
    df=df_score,
    target_table_fqn=f"{SCHEMA_GOLD}.gold_dp_score_saude_e_propensao_pj",
    contract_path=CONTRACT_PATH,
    environment=ENV,
    audit_table_fqn=f"{SCHEMA_GOLD}.alice_observability_audit_log",
)

print(f"-> {SCHEMA_GOLD}.gold_dp_score_saude_e_propensao_pj certificada e criada com sucesso.")