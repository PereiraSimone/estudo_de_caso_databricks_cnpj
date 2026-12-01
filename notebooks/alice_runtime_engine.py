"""
A.L.I.C.E. (Adaptive Logic for Ingestion and Continuous Evaluation)
Módulo de Validação em Tempo de Execução (Frente 2) e Circuit-Breaker para PySpark.

Integra contratos declarativos em YAML (SodaCL / Data Contract Specification - DCS/ODCS)
diretamente aos DataFrames distribuídos do Apache Spark por meio da biblioteca
`soda-core-spark-df==3.3.2`, sem necessidade de movimentação de dados para fora do cluster.

Autora: Simone Pereira Pinto (Escola Politécnica da USP - PECE, 2026)
"""

from __future__ import annotations

import datetime
import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import yaml
from pyspark.sql import DataFrame, SparkSession

try:
    from soda.scan import Scan
except ImportError as exc:  # pragma: no cover
    Scan = None  # type: ignore[assignment]
    _SODA_IMPORT_ERROR = exc
else:
    _SODA_IMPORT_ERROR = None


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [A.L.I.C.E. Engine] - %(levelname)s - %(message)s",
)
logger = logging.getLogger("ALICE_Runtime_Engine")


class AliceCircuitBreakerError(RuntimeError):
    """
    Exceção disparada pelo mecanismo Circuit-Breaker do framework A.L.I.C.E.
    quando uma verificação crítica de qualidade ou de esquema é reprovada em runtime.
    Impede a persistência (saveAsTable) e a propagação de anomalias silenciosas
    para as camadas analíticas subsequentes (Silver -> Gold).
    """

    def __init__(self, message: str, audit_payload: Dict[str, Any]):
        super().__init__(message)
        self.audit_payload = audit_payload
        self.exit_code = 1


@dataclass
class AliceCheckResult:
    """Representa o resultado individual de uma regra auditada pelo motor A.L.I.C.E."""

    field_or_scope: str
    check_name: str
    dimension: str
    expected_value: str
    measured_value: str
    status: str  # PASSED | FAILED | WARNING


@dataclass
class AliceAuditReport:
    """Balanço consolidado da auditoria de um Produto de Dados (conforme Quadro 6 da monografia)."""

    data_product: str
    environment: str
    timestamp_utc: str
    total_checks: int = 0
    failed_checks: int = 0
    warning_checks: int = 0
    global_decision: str = "PASS"  # PASS | BLOCK
    exit_code: int = 0
    check_results: List[AliceCheckResult] = field(default_factory=list)
    raw_soda_logs: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "framework": "A.L.I.C.E. (Adaptive Logic for Ingestion and Continuous Evaluation)",
            "engine": "soda-core-spark-df==3.3.2",
            "data_product": self.data_product,
            "environment": self.environment,
            "timestamp_utc": self.timestamp_utc,
            "summary": {
                "total_checks": self.total_checks,
                "failed_checks": self.failed_checks,
                "warning_checks": self.warning_checks,
                "global_decision": self.global_decision,
                "exit_code": self.exit_code,
            },
            "checks": [
                {
                    "field_or_scope": c.field_or_scope,
                    "check_name": c.check_name,
                    "dimension": c.dimension,
                    "expected_value": c.expected_value,
                    "measured_value": c.measured_value,
                    "status": c.status,
                }
                for c in self.check_results
            ],
        }


class AliceRuntimeEngine:
    """
    Motor de Qualidade de Dados A.L.I.C.E. (Frente 2 - Runtime Data Quality & Circuit-Breaker).

    Responsabilidades na Matriz RACI (Quadro 2 da Monografia):
    - Consome contratos YAML (SodaCL puro ou contratos híbridos ODCS/DCS com bloco SodaCL)
      escritos e versionados por QA / Negócios.
    - Executa as verificações em memória sobre a SparkSession ativa via `soda-core-spark-df`.
    - Atua como Circuit-Breaker antes da materialização na camada Gold Refined.
    - Emite payload estruturado de observabilidade para logs, tabelas Delta de auditoria ou alertas.
    """

    CNPJ_ALPHANUMERIC_REGEX = r"^[A-Z0-9]{12}[0-9]{2}$"

    def __init__(
        self,
        spark: SparkSession,
        environment: str = "homolog",
        data_source_name: str = "spark_df",
        fail_on_warning: bool = False,
    ):
        if not isinstance(spark, SparkSession):
            raise TypeError("O parâmetro 'spark' deve ser uma instância ativa de pyspark.sql.SparkSession.")
        self.spark = spark
        self.environment = environment
        self.data_source_name = data_source_name
        self.fail_on_warning = fail_on_warning

    @staticmethod
    def _map_odcs_type_to_spark(odcs_type: str) -> str:
        """Converte tipos lógicos ODCS/DCS para os tipos físicos esperados pelo SodaCL no Spark."""
        mapping = {
            "string": "string",
            "text": "string",
            "varchar": "string",
            "boolean": "boolean",
            "bool": "boolean",
            "decimal": "decimal",
            "numeric": "decimal",
            "double": "double",
            "float": "float",
            "integer": "int",
            "int": "int",
            "long": "bigint",
            "bigint": "bigint",
            "date": "date",
            "timestamp": "timestamp",
        }
        return mapping.get(str(odcs_type).lower(), str(odcs_type).lower())

    def compile_sodacl_from_contract(
        self,
        contract_path: str,
        target_view_name: str,
    ) -> Tuple[str, List[str]]:
        """
        Lê um arquivo YAML de contrato (seja SodaCL nativo como no Quadro 5 da monografia,
        seja um contrato ODCS/DCS em `contracts/*.yaml`) e retorna a string YAML SodaCL
        pronta para execução pelo `soda-core-spark-df`, além de eventuais avisos de governança.
        """
        if not os.path.exists(contract_path):
            raise FileNotFoundError(f"Contrato YAML não encontrado em: {contract_path}")

        with open(contract_path, "r", encoding="utf-8") as fp:
            raw_text = fp.read()

        parsed = yaml.safe_load(raw_text)
        if not isinstance(parsed, dict):
            raise ValueError(f"Estrutura YAML inválida no contrato: {contract_path}")

        governance_warnings: List[str] = []

        # Caso 1: O arquivo já é um manifesto SodaCL nativo ("checks for <table_name>:")
        for key in parsed.keys():
            if str(key).strip().startswith("checks for "):
                sodacl_dict = {f"checks for {target_view_name}": parsed[key]}
                return yaml.safe_dump(sodacl_dict, sort_keys=False, allow_unicode=True), governance_warnings

        # Caso 2: Contrato no formato DCS / ODCS (spec: odcs ou dataContractSpecification)
        spec_type = str(parsed.get("spec", parsed.get("dataContractSpecification", "dcs"))).lower()
        if "odcs" not in spec_type:
            governance_warnings.append(
                "Data Contract Specification (DCS) detectado. Recomenda-se converter para Open Data Contract Standard (ODCS) com 'datacontract export --format odcs'."
            )

        checks_list: List[Dict[str, Any]] = [
            {
                "row_count > 0": {
                    "name": f"O produto de dados {target_view_name} não pode estar vazio (Consistência Volumétrica)"
                }
            }
        ]

        models = parsed.get("models", {})
        model_def = models.get(target_view_name) or (next(iter(models.values())) if models else {})
        fields_def: Dict[str, Any] = model_def.get("fields", {})

        expected_column_types: Dict[str, str] = {}
        required_columns: List[str] = []

        for col_name, col_meta in fields_def.items():
            if not isinstance(col_meta, dict):
                continue

            col_type = col_meta.get("type")
            if col_type:
                expected_column_types[col_name] = self._map_odcs_type_to_spark(col_type)
                required_columns.append(col_name)

            # Dimensão de Completude
            if col_meta.get("required") is True:
                checks_list.append(
                    {
                        f"missing_count({col_name}) = 0": {
                            "name": f"Check that field {col_name} has no missing values"
                        }
                    }
                )

            # Dimensão de Unicidade
            if col_meta.get("unique") is True:
                checks_list.append(
                    {
                        f"duplicate_count({col_name}) = 0": {
                            "name": f"Não deve haver registros duplicados de {col_name} no mesmo snapshot"
                        }
                    }
                )

            # Dimensão de Validade Sintática (Regex customizada ou padrão CNPJ Alfanumérico IN RFB 2.229/2024)
            pattern = col_meta.get("pattern") or (
                self.CNPJ_ALPHANUMERIC_REGEX if col_name == "nr_cnpj" else None
            )
            if pattern:
                checks_list.append(
                    {
                        f"invalid_count({col_name}) = 0": {
                            "name": f"Validação de formato de {col_name} (Regex: {pattern})",
                            "valid format": "regex",
                            "valid regex": pattern,
                        }
                    }
                )

        # Dimensão de Validade de Metadados e Tipagem Física (Schema Enforcement - Quadro 5)
        if expected_column_types:
            checks_list.append(
                {
                    "schema": {
                        "name": f"Validação de presença física e tipagem das colunas do contrato ({target_view_name})",
                        "fail": {
                            "when required column missing": required_columns,
                            "when wrong column type": expected_column_types,
                        },
                    }
                }
            )

        # Anexa regras SodaCL explícitas caso o contrato ODCS possua uma seção 'sodacl_checks' ou 'quality'
        extra_checks = parsed.get("sodacl_checks") or model_def.get("quality") or []
        if isinstance(extra_checks, list):
            for item in extra_checks:
                if isinstance(item, dict) and "rule" not in item:
                    checks_list.append(item)

        sodacl_payload = {f"checks for {target_view_name}": checks_list}
        return yaml.safe_dump(sodacl_payload, sort_keys=False, allow_unicode=True), governance_warnings

    def validate_and_gate(
        self,
        df: DataFrame,
        data_product_name: str,
        contract_path: Optional[str] = None,
        sodacl_yaml_str: Optional[str] = None,
        audit_table_name: Optional[str] = None,
    ) -> AliceAuditReport:
        """
        Executa a auditoria em tempo de execução sobre o DataFrame PySpark distribuído
        usando `soda-core-spark-df==3.3.2` e aciona o Circuit-Breaker caso haja reprovação.

        Args:
            df: DataFrame PySpark a ser validado antes da escrita na camada Gold/Silver.
            data_product_name: Nome lógico da tabela/produto (ex: 'gold_dp_cnpj_estabelecimentos_360').
            contract_path: Caminho para o arquivo YAML do contrato (Quadro 5 / ODCS).
            sodacl_yaml_str: String YAML SodaCL direta (opcional se `contract_path` for informado).
            audit_table_name: Nome opcional de tabela Delta para persistir o log de observabilidade.

        Returns:
            AliceAuditReport caso todas as regras críticas sejam aprovadas (Exit Code 0).

        Raises:
            AliceCircuitBreakerError: Caso qualquer regra crítica falhe (Exit Code 1).
        """
        if Scan is None:
            raise RuntimeError(
                "A biblioteca 'soda-core-spark-df==3.3.2' não está instalada no ambiente Python atual. "
                f"Erro original: {_SODA_IMPORT_ERROR}"
            )

        if not contract_path and not sodacl_yaml_str:
            raise ValueError("Informe 'contract_path' ou 'sodacl_yaml_str' para executar a validação A.L.I.C.E.")

        # 1. Registra o DataFrame como TempView para leitura em memória pelo soda-core-spark-df
        df.createOrReplaceTempView(data_product_name)
        logger.info(
            "Iniciando auditoria em memória A.L.I.C.E. para o produto '%s' no ambiente [%s]...",
            data_product_name,
            self.environment.upper(),
        )

        governance_warnings: List[str] = []
        if contract_path:
            compiled_sodacl, governance_warnings = self.compile_sodacl_from_contract(
                contract_path=contract_path,
                target_view_name=data_product_name,
            )
        else:
            compiled_sodacl = sodacl_yaml_str or ""

        # 2. Configura e executa o Scan nativo do soda-core-spark-df na mesma JVM / SparkSession
        scan = Scan()
        scan.set_Verbose(True)
        scan.set_data_source_name(self.data_source_name)
        scan.add_spark_session(self.spark, data_source_name=self.data_source_name)
        scan.add_sodacl_yaml_str(compiled_sodacl)

        exit_code = scan.execute()
        scan_results = scan.get_scan_results()
        logs_text = scan.get_logs_text()

        # 3. Constrói o relatório de observabilidade (Quadro 6 da Monografia)
        report = AliceAuditReport(
            data_product=data_product_name,
            environment=self.environment,
            timestamp_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
            raw_soda_logs=logs_text,
        )

        for check in scan_results.get("checks", []):
            outcome = str(check.get("outcome", "")).upper()
            status_map = {"PASS": "PASSED", "FAIL": "FAILED", "WARN": "WARNING"}
            mapped_status = status_map.get(outcome, outcome or "UNKNOWN")

            check_name = check.get("name") or check.get("definition", "SodaCL Check")
            col_name = check.get("column") or "Tabela / Esquema"
            diagnostics = check.get("diagnostics", {})
            measured_val = str(diagnostics.get("value", "N/A"))

            # Inferência da dimensão de qualidade conforme Seção 2.3 e Quadro 5 da monografia
            definition_lower = str(check.get("definition", "")).lower()
            if "missing_count" in definition_lower:
                dimension = "Completude"
                expected_val = "0"
            elif "duplicate_count" in definition_lower:
                dimension = "Unicidade"
                expected_val = "0"
            elif "invalid_count" in definition_lower:
                dimension = "Validade Sintática (IN RFB 2.229/2024)"
                expected_val = "0 (^[A-Z0-9]{12}[0-9]{2}$)"
            elif "schema" in definition_lower:
                dimension = "Validade de Metadados"
                expected_val = "Conformidade de Esquema e Tipagem"
            elif "row_count" in definition_lower:
                dimension = "Consistência Volumétrica (Razoabilidade)"
                expected_val = "> 0"
            else:
                dimension = "Governança DataOps"
                expected_val = "Conforme Contrato"

            report.check_results.append(
                AliceCheckResult(
                    field_or_scope=col_name,
                    check_name=check_name,
                    dimension=dimension,
                    expected_value=expected_val,
                    measured_value=measured_val,
                    status=mapped_status,
                )
            )

        for warn_msg in governance_warnings:
            report.check_results.append(
                AliceCheckResult(
                    field_or_scope="Especificação do Arquivo",
                    check_name="Conformidade com o padrão Open Data Contract Standard (ODCS)",
                    dimension="Governança de Metadados",
                    expected_value="ODCS",
                    measured_value="DCS",
                    status="WARNING",
                )
            )
            logger.warning(warn_msg)

        has_failures = scan.has_check_fails() or scan.has_error_logs() or (exit_code != 0 and not scan.has_checks_warn_or_fail())
        has_warnings = scan.has_check_warns() or bool(governance_warnings)

        report.total_checks = len(report.check_results)
        report.failed_checks = sum(1 for c in report.check_results if c.status == "FAILED")
        report.warning_checks = sum(1 for c in report.check_results if c.status == "WARNING")

        if has_failures or (self.fail_on_warning and has_warnings):
            report.global_decision = "BLOCK"
            report.exit_code = 1
        else:
            report.global_decision = "PASS"
            report.exit_code = 0

        # 4. Emite payload de observabilidade no console/log e opcionalmente grava em tabela Delta
        logger.info("Balanço de Auditoria A.L.I.C.E.:\n%s", json.dumps(report.to_dict(), indent=2, ensure_ascii=False))

        if audit_table_name:
            self._persist_audit_log(report, audit_table_name)

        # 5. Atuação do Circuit-Breaker (Seção 3.2.2 e Seção 4.2 da Monografia)
        if report.global_decision == "BLOCK":
            error_msg = (
                f"[CIRCUIT-BREAKER ACIONADO] O motor A.L.I.C.E. bloqueou a promoção do produto "
                f"'{data_product_name}' no ambiente '{self.environment}'. "
                f"Verificações reprovadas: {report.failed_checks} (Exit Code {report.exit_code})."
            )
            logger.error(error_msg)
            raise AliceCircuitBreakerError(error_msg, audit_payload=report.to_dict())

        logger.info(
            "[QUALITY GATE APROVADO] Produto '%s' certificado pelo motor A.L.I.C.E. (Exit Code 0).",
            data_product_name,
        )
        return report

    def _persist_audit_log(self, report: AliceAuditReport, audit_table_name: str) -> None:
        """Persiste o histórico de observabilidade em uma tabela Delta de governança."""
        try:
            rows = [
                (
                    report.data_product,
                    report.environment,
                    report.timestamp_utc,
                    c.field_or_scope,
                    c.check_name,
                    c.dimension,
                    c.expected_value,
                    c.measured_value,
                    c.status,
                    report.global_decision,
                    report.exit_code,
                )
                for c in report.check_results
            ]
            columns = [
                "data_product",
                "environment",
                "timestamp_utc",
                "field_or_scope",
                "check_name",
                "dimension",
                "expected_value",
                "measured_value",
                "status",
                "global_decision",
                "exit_code",
            ]
            audit_df = self.spark.createDataFrame(rows, columns)
            audit_df.write.format("delta").mode("append").saveAsTable(audit_table_name)
            logger.info("Registros de observabilidade persistidos em '%s'.", audit_table_name)
        except Exception as exc:  # pragma: no cover
            logger.warning("Não foi possível persistir log na tabela Delta '%s': %s", audit_table_name, exc)


def write_certified_gold_table(
    spark: SparkSession,
    df: DataFrame,
    target_table_fqn: str,
    contract_path: str,
    environment: str = "homolog",
    partition_by: Optional[List[str]] = None,
    audit_table_fqn: Optional[str] = None,
) -> AliceAuditReport:
    """
    Helper de alto nível para os notebooks da camada Gold Refined:
    1. Executa o motor A.L.I.C.E. (soda-core-spark-df==3.3.2) em memória sobre o DataFrame.
    2. Aciona o Circuit-Breaker antes da escrita caso o contrato seja violado.
    3. Persiste a tabela Delta somente se todas as regras forem aprovadas (Exit Code 0).

    Exemplo de uso no notebook `1_gold_dp_cnpj_estabelecimentos_360.py`:
        write_certified_gold_table(
            spark=spark,
            df=df_gold_360,
            target_table_fqn=f"{SCHEMA_GOLD}.gold_dp_cnpj_estabelecimentos_360",
            contract_path="../../contracts/gold_dp_cnpj_estabelecimentos_360.yaml",
            environment=ENV,
            partition_by=["sg_uf"],
        )
    """
    short_table_name = target_table_fqn.split(".")[-1]
    engine = AliceRuntimeEngine(spark=spark, environment=environment)

    report = engine.validate_and_gate(
        df=df,
        data_product_name=short_table_name,
        contract_path=contract_path,
        audit_table_name=audit_table_fqn,
    )

    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)

    writer.saveAsTable(target_table_fqn)
    logger.info("Tabela certificada '%s' gravada com sucesso no Delta Lake.", target_table_fqn)
    return report