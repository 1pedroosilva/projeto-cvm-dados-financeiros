# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,DOCUMENTAÇÃO
# MAGIC %md
# MAGIC # Criação de Schemas e Tabelas Unity Catalog
# MAGIC
# MAGIC ## Objetivo
# MAGIC Estabelecer a estrutura de dados do projeto via DDL explícito.
# MAGIC
# MAGIC ## O que é criado
# MAGIC * **4 schemas**: Bronze, Silver, Gold e Apoio
# MAGIC * **7 tabelas Bronze**: 101_dre_dfp, 102_bpa_dfp, 103_bpp_dfp, 104_dfc_dfp, 105_dva_dfp, 106_dra_dfp, 107_dmpl_dfp
# MAGIC * **7 tabelas Silver**: 201_dre_dfp, 202_bpa_dfp, 203_bpp_dfp, 204_dfc_dfp, 205_dva_dfp, 206_dra_dfp, 207_dmpl_dfp
# MAGIC * **3 tabelas de apoio**: controle_ingestao, observabilidade_execucoes, observabilidade_guardrails
# MAGIC
# MAGIC ## Características
# MAGIC * **Idempotente**: todas as instruções usam `CREATE IF NOT EXISTS`
# MAGIC * **Convergência de schema (drift-check)**: após os CREATEs, cada tabela do DDL é comparada com o schema real do UC — coluna faltante é adicionada via `ALTER TABLE ADD COLUMN` (aditivo, sem risco aos dados); divergência de tipo, coluna fora do DDL ou tabela fora do DDL **PARA** com relatório
# MAGIC * **Substituição de tabela**: nunca automática — `DROP TABLE` manual + rerun é decisão consciente

# COMMAND ----------

# DBTITLE 1,CARREGAR CONFIG
# MAGIC %run ./config_parametros

# COMMAND ----------

# DBTITLE 1,CRIAÇÃO DE SCHEMAS
spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA_BRONZE}
COMMENT 'Camada Bronze - Ingestão bruta de dados da CVM sem transformações'
""")

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA_SILVER}
COMMENT 'Camada Silver - Dados transformados, limpos e padronizados'
""")

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA_GOLD}
COMMENT 'Camada Gold - Métricas de negócio e agregações para análise'
""")

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA_APOIO}
COMMENT 'Schema de apoio - tabelas de controle, observabilidade e configuração do pipeline'
""")

print("✅ Schemas criados: Bronze, Silver, Gold, Apoio")

# COMMAND ----------

# DBTITLE 1,BRONZE - 101_dre_dfp
DDL_BRONZE_101_DRE_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.101_dre_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'DRE consolidada - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_101_DRE_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 102_bpa_dfp
DDL_BRONZE_102_BPA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.102_bpa_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'BPA consolidado - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_102_BPA_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 103_bpp_dfp
DDL_BRONZE_103_BPP_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.103_bpp_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'BPP consolidado - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_103_BPP_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 104_dfc_dfp
DDL_BRONZE_104_DFC_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.104_dfc_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'DFC consolidada (métodos direto e indireto unidos) - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_104_DFC_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 105_dva_dfp
DDL_BRONZE_105_DVA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.105_dva_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'DVA consolidada - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_105_DVA_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 106_dra_dfp
DDL_BRONZE_106_DRA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.106_dra_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC STRING,
  DT_FIM_EXERC STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'DRA consolidada - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_106_DRA_DFP)

# COMMAND ----------

# DBTITLE 1,BRONZE - 107_dmpl_dfp
DDL_BRONZE_107_DMPL_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_BRONZE}.107_dmpl_dfp (
  CNPJ_CIA STRING,
  DT_REFER STRING,
  VERSAO STRING,
  DENOM_CIA STRING,
  CD_CVM STRING,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC STRING,
  DT_FIM_EXERC STRING,
  COLUNA_DF STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA STRING,
  ST_CONTA_FIXA STRING,
  _versao_ingestao INT,
  _last_modified_cvm STRING,
  _ingest_ts TIMESTAMP,
  _source_file STRING
) USING DELTA
COMMENT 'DMPL consolidada - Dados brutos da CVM. Append-only com versionamento.'
"""
spark.sql(DDL_BRONZE_107_DMPL_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 201_dre_dfp
DDL_SILVER_201_DRE_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.201_dre_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC DATE,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING,
  TIPO_ESTRUTURAL STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'DRE transformada - Dados limpos, tipados e enriquecidos. Particionada por ano.'
"""
spark.sql(DDL_SILVER_201_DRE_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 202_bpa_dfp
DDL_SILVER_202_BPA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.202_bpa_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'BPA transformado - Dados limpos, tipados e enriquecidos. Particionada por ano.'
"""
spark.sql(DDL_SILVER_202_BPA_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 203_bpp_dfp
DDL_SILVER_203_BPP_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.203_bpp_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'BPP transformado - Dados limpos, tipados e enriquecidos. Particionada por ano.'
"""
spark.sql(DDL_SILVER_203_BPP_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 204_dfc_dfp
DDL_SILVER_204_DFC_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.204_dfc_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC DATE,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING,
  METODO_DFC STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'DFC transformada - Dados limpos, tipados e enriquecidos (METODO_DFC derivado de GRUPO_DFP). Particionada por ano.'
"""
spark.sql(DDL_SILVER_204_DFC_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 205_dva_dfp
DDL_SILVER_205_DVA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.205_dva_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC DATE,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'DVA transformada - Dados limpos, tipados e enriquecidos. Particionada por ano.'
"""
spark.sql(DDL_SILVER_205_DVA_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 206_dra_dfp
DDL_SILVER_206_DRA_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.206_dra_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC DATE,
  DT_FIM_EXERC DATE,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'DRA transformada - Dados limpos, tipados e enriquecidos. Particionada por ano.'
"""
spark.sql(DDL_SILVER_206_DRA_DFP)

# COMMAND ----------

# DBTITLE 1,SILVER - 207_dmpl_dfp
DDL_SILVER_207_DMPL_DFP = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_SILVER}.207_dmpl_dfp (
  CNPJ_CIA STRING,
  DT_REFER DATE,
  VERSAO INT,
  DENOM_CIA STRING,
  CD_CVM INT,
  GRUPO_DFP STRING,
  MOEDA STRING,
  ESCALA_MOEDA STRING,
  ORDEM_EXERC STRING,
  DT_INI_EXERC DATE,
  DT_FIM_EXERC DATE,
  COLUNA_DF STRING,
  CD_CONTA STRING,
  DS_CONTA STRING,
  VL_CONTA DOUBLE,
  ANO INT,
  TRIMESTRE INT,
  MES INT,
  DT_PROCESSAMENTO TIMESTAMP,
  ST_CONTA_FIXA STRING,
  NIVEL_CONTA INT,
  CD_CONTA_PAI STRING,
  CD_CONTA_RAIZ STRING,
  TIPO_CONTA STRING
) USING DELTA
PARTITIONED BY (ANO)
COMMENT 'DMPL transformada - Dados limpos, tipados e enriquecidos. Particionada por ano. Única fonte com COLUNA_DF (componente do PL, EDA_007).'
"""
spark.sql(DDL_SILVER_207_DMPL_DFP)

# COMMAND ----------

# DBTITLE 1,APOIO - controle_ingestao
DDL_APOIO_CONTROLE_INGESTAO = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.controle_ingestao (
  fonte STRING COMMENT 'Identificador da fonte (dre, bpa, bpp, dre_silver, etc.)',
  ano INT COMMENT 'Ano fiscal do arquivo',
  arquivo STRING COMMENT 'Nome do arquivo ou tabela destino',
  last_modified_cvm TIMESTAMP COMMENT 'Last-Modified HTTP do arquivo na CVM',
  versao_ingestao INT COMMENT 'Versão sequencial de ingestão',
  ingest_ts TIMESTAMP COMMENT 'Timestamp da ingestão',
  status STRING COMMENT 'SUCCESS, FAILED',
  mensagem STRING COMMENT 'Mensagem de erro ou observações',
  bytes_arquivo BIGINT COMMENT 'Tamanho do arquivo em bytes',
  id_execucao STRING COMMENT 'FK para observabilidade_execucoes.id_execucao'
) USING DELTA
COMMENT 'Controle de ingestão - rastreia cada ingestão fonte/ano e detecta atualizações CVM'
"""
spark.sql(DDL_APOIO_CONTROLE_INGESTAO)

# COMMAND ----------

# DBTITLE 1,APOIO - observabilidade_execucoes
DDL_APOIO_OBSERVABILIDADE_EXECUCOES = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.observabilidade_execucoes (
  id_execucao STRING COMMENT 'UUID único por execução',
  job_id BIGINT COMMENT 'ID do job Databricks',
  job_name STRING COMMENT 'Nome do job',
  run_id BIGINT COMMENT 'ID da run do job',
  task_key STRING COMMENT 'Chave da task dentro do job',
  notebook_path STRING COMMENT 'Caminho do notebook executado',
  etapa STRING COMMENT 'verificacao, download, bronze, silver',
  fonte STRING COMMENT 'dre, bpa, bpp, landing',
  ano INT COMMENT 'Ano processado (NULL se múltiplos)',
  inicio_ts TIMESTAMP COMMENT 'Início da execução',
  fim_ts TIMESTAMP COMMENT 'Fim da execução',
  duracao_segundos DOUBLE COMMENT 'Duração em segundos',
  status STRING COMMENT 'SUCCESS, ERROR, SKIPPED, PARTIAL',
  arquivos_verificados INT COMMENT 'Arquivos verificados na CVM (landing)',
  arquivos_baixados INT COMMENT 'Arquivos baixados (landing)',
  arquivos_arquivados INT COMMENT 'Arquivos arquivados (landing)',
  arquivos_ignorados INT COMMENT 'Arquivos já atualizados (landing)',
  registros_processados BIGINT COMMENT 'Registros processados (bronze/silver)',
  bytes_baixados BIGINT COMMENT 'Bytes baixados da CVM (landing)',
  bytes_arquivados BIGINT COMMENT 'Bytes arquivados (landing)',
  last_modified_cvm TIMESTAMP COMMENT 'Last-Modified do arquivo CVM',
  url_cvm STRING COMMENT 'URL do arquivo CVM',
  tipo_erro STRING COMMENT 'Tipo do erro (ex: ValueError)',
  mensagem_erro STRING COMMENT 'Mensagem de erro (até 2000 chars)',
  trigger_type STRING COMMENT 'SCHEDULED, ONE_TIME, etc.',
  parametros STRING COMMENT 'Parâmetros do job (JSON)',
  created_at TIMESTAMP COMMENT 'Timestamp de criação do registro'
) USING DELTA
COMMENT 'Observabilidade - execuções do pipeline CVM com métricas de arquivos, dados e erros'
"""
spark.sql(DDL_APOIO_OBSERVABILIDADE_EXECUCOES)

# COMMAND ----------

# DBTITLE 1,APOIO - observabilidade_guardrails
DDL_APOIO_OBSERVABILIDADE_GUARDRAILS = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.observabilidade_guardrails (
  id_check STRING COMMENT 'UUID único por check',
  id_execucao STRING COMMENT 'FK para observabilidade_execucoes.id_execucao',
  etapa STRING COMMENT 'bronze, silver, gold',
  fonte STRING COMMENT 'dre, bpa, bpp',
  ano INT COMMENT 'Ano validado',
  nome_guardrail STRING COMMENT 'Nome descritivo do guardrail',
  tipo_check STRING COMMENT 'schema_check, row_count, uniqueness, empty_file, empty_table',
  resultado STRING COMMENT 'PASS, FAIL, WARN',
  esperado STRING COMMENT 'Valor esperado',
  encontrado STRING COMMENT 'Valor encontrado',
  registros_afetados BIGINT COMMENT 'Registros que falharam',
  detalhes STRING COMMENT 'Mensagem adicional',
  ts_check TIMESTAMP COMMENT 'Momento do check'
) USING DELTA
COMMENT 'Observabilidade - validações de qualidade de dados do pipeline CVM'
"""
spark.sql(DDL_APOIO_OBSERVABILIDADE_GUARDRAILS)

# COMMAND ----------

# DBTITLE 1,APOIO - observabilidade_jobs
DDL_APOIO_OBSERVABILIDADE_JOBS = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.observabilidade_jobs (
  job_id BIGINT COMMENT 'ID do job no Databricks',
  job_name STRING COMMENT 'Nome do job',
  run_id BIGINT COMMENT 'ID da execução (run) do job',
  trigger_type STRING COMMENT 'SCHEDULED, ONE_TIME, etc.',
  inicio_ts TIMESTAMP COMMENT 'Início do run (primeira task)',
  fim_ts TIMESTAMP COMMENT 'Fim do run (última task)',
  duracao_segundos DOUBLE COMMENT 'Wall-clock total (inclui gaps)',
  status STRING COMMENT 'SUCCESS, ERROR, PARTIAL',
  created_at TIMESTAMP COMMENT 'Timestamp de criação do registro'
) USING DELTA
COMMENT 'Rastreia execuções de jobs (uma linha por run). MERGE idempotente via (job_id, run_id).'
"""
spark.sql(DDL_APOIO_OBSERVABILIDADE_JOBS)

# COMMAND ----------

# DBTITLE 1,APOIO - jobs_metadata
DDL_APOIO_JOBS_METADATA = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.jobs_metadata (
  job_id BIGINT COMMENT 'ID do job no Databricks',
  job_name STRING COMMENT 'Nome do job (com prefixo de deploy do ambiente)',
  ambiente STRING COMMENT 'Ambiente do job (dev, test, ci)',
  ativo BOOLEAN COMMENT 'Indica se o job tem runs recentes',
  atualizado_em TIMESTAMP COMMENT 'Timestamp da última atualização do registro'
) USING DELTA
COMMENT 'Lookup: job_id → (job_name, ambiente). Enriquece observabilidade_runs via JOIN. MERGE idempotente via job_id.'
"""
spark.sql(DDL_APOIO_JOBS_METADATA)

# COMMAND ----------

# DBTITLE 1,APOIO - observabilidade_runs
DDL_APOIO_OBSERVABILIDADE_RUNS = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.observabilidade_runs (
  run_id                      BIGINT    COMMENT 'CAST(system.run_id AS BIGINT)',
  job_id                      BIGINT    COMMENT 'CAST(system.job_id AS BIGINT)',
  workspace_id                STRING    COMMENT 'ID do workspace (comum a dev e test)',
  trigger_type                STRING    COMMENT 'Tipo de trigger (CRON, ONETIME, etc.)',
  result_state                STRING    COMMENT 'Estado final do run (SUCCEEDED, ERROR, etc.)',
  run_type                    STRING    COMMENT 'Tipo do run (JOB_RUN, WORKFLOW_RUN, etc.)',
  period_start_time           TIMESTAMP COMMENT 'Inicio do run (UTC)',
  period_end_time             TIMESTAMP COMMENT 'Fim do run (UTC)',
  execution_duration_seconds  BIGINT    COMMENT 'Duracao de execucao (0 no nivel job - usar tasks)',
  run_duration_seconds        BIGINT    COMMENT 'Duracao total do run (0 no nivel job)',
  job_name                    STRING    COMMENT 'Enriquecido via JOIN jobs_metadata (sem prefixo de deploy)',
  ambiente                    STRING    COMMENT 'Ambiente do job (dev, test) - de jobs_metadata',
  ingested_at                 TIMESTAMP COMMENT 'Timestamp de ingestao'
) USING DELTA
COMMENT 'Espelho de system.lakeflow.job_run_timeline. MERGE incremental diario via 005_transposicao_system.'
"""
spark.sql(DDL_APOIO_OBSERVABILIDADE_RUNS)

# COMMAND ----------

# DBTITLE 1,APOIO - observabilidade_tasks
DDL_APOIO_OBSERVABILIDADE_TASKS = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.observabilidade_tasks (
  run_id                      BIGINT    COMMENT 'CAST(system.run_id AS BIGINT) = TASK run ID',
  job_run_id                  BIGINT    COMMENT 'CAST(system.job_run_id AS BIGINT) = PARENT JOB run ID',
  task_key                    STRING    COMMENT 'Chave da task no job',
  workspace_id                STRING    COMMENT 'ID do workspace',
  result_state                STRING    COMMENT 'Estado final da task',
  period_start_time           TIMESTAMP COMMENT 'Inicio da task (UTC)',
  period_end_time             TIMESTAMP COMMENT 'Fim da task (UTC)',
  execution_duration_seconds  BIGINT    COMMENT 'Duracao de execucao da task (populado)',
  setup_duration_seconds      BIGINT    COMMENT 'Duracao da fase de setup',
  cleanup_duration_seconds    BIGINT    COMMENT 'Duracao da fase de cleanup',
  termination_code            STRING    COMMENT 'Codigo de termino da task',
  ingested_at                 TIMESTAMP COMMENT 'Timestamp de ingestao'
) USING DELTA
COMMENT 'Espelho de system.lakeflow.job_task_run_timeline. MERGE incremental diario via 005_transposicao_system.'
"""
spark.sql(DDL_APOIO_OBSERVABILIDADE_TASKS)

# COMMAND ----------

# DBTITLE 1,APOIO - base_unificada (view)
spark.sql(f"""
CREATE OR REPLACE VIEW {SCHEMA_APOIO}.base_unificada AS
SELECT
  r.run_id,
  r.job_id,
  r.job_name,
  r.trigger_type,
  r.result_state,
  r.period_start_time,
  r.period_end_time,
  r.ambiente,
  r.workspace_id,
  DATEDIFF(SECOND, r.period_start_time, r.period_end_time) AS duracao_run_segundos,
  t.task_key,
  t.result_state AS task_result_state,
  t.execution_duration_seconds AS task_duracao_segundos,
  t.period_start_time AS task_period_start_time,
  t.period_end_time AS task_period_end_time,
  e.id_execucao,
  e.etapa,
  e.fonte,
  e.ano,
  e.registros_processados,
  e.duracao_segundos,
  e.created_at AS execucao_created_at
FROM {SCHEMA_APOIO}.observabilidade_runs r
  INNER JOIN {SCHEMA_APOIO}.observabilidade_tasks t ON r.run_id = t.job_run_id
  LEFT JOIN {SCHEMA_APOIO}.observabilidade_execucoes e ON t.job_run_id = e.run_id
    AND t.task_key = e.task_key
""")

# COMMAND ----------

# DBTITLE 1,APOIO - jobs_metadata (população)
spark.sql(f"""
MERGE INTO {SCHEMA_APOIO}.jobs_metadata AS t
USING (
  WITH jobs_latest AS (
    SELECT
      job_id,
      name,
      tags,
      change_time
    FROM system.lakeflow.jobs
    WHERE workspace_id = '7474657818873516'
      AND delete_time IS NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY change_time DESC) = 1
  ),
  runs_post_baseline AS (
    SELECT DISTINCT CAST(job_id AS BIGINT) AS job_id
    FROM system.lakeflow.job_run_timeline
    WHERE period_start_time >= '2026-09-29'
      AND workspace_id = '7474657818873516'
  )
  SELECT
    r.job_id,
    regexp_replace(j.name, '^\\[.*?\\] ', '') AS job_name,
    j.tags['ambiente'] AS ambiente,
    true AS ativo,
    current_timestamp() AS atualizado_em
  FROM runs_post_baseline r
  INNER JOIN jobs_latest j ON CAST(j.job_id AS BIGINT) = r.job_id
  WHERE j.tags['ambiente'] = '{AMBIENTE}'
) AS s
ON t.job_id = s.job_id
WHEN MATCHED THEN UPDATE SET
  job_name = s.job_name,
  ambiente = s.ambiente,
  ativo = s.ativo,
  atualizado_em = s.atualizado_em
WHEN NOT MATCHED THEN INSERT
  (job_id, job_name, ambiente, ativo, atualizado_em)
  VALUES (s.job_id, s.job_name, s.ambiente, s.ativo, s.atualizado_em)
""")

# COMMAND ----------

# DBTITLE 1,CONVERGÊNCIA DE SCHEMA (DRIFT-CHECK)
# Guardrail estrutural: compara cada tabela do DDL com o schema real do Unity Catalog.
# - Coluna faltante: ALTER TABLE ADD COLUMN automático (aditivo, sem risco aos dados)
# - Tipo divergente, coluna fora do DDL ou tabela fora do DDL: PARAR com relatório
# - Substituição de tabela: nunca automática - DROP TABLE manual é decisão consciente
import re

# information_schema retorna os tipos em MAIUSCULAS (BIGINT aparece como LONG)
_TIPO_UC = {"STRING": "STRING", "INT": "INT", "BIGINT": "LONG", "DOUBLE": "DOUBLE",
            "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "BOOLEAN": "BOOLEAN"}

_ddls = [v for k, v in sorted(globals().items()) if k.startswith("DDL_")]
assert len(_ddls) == 21, f"esperado 21 DDLs, encontrado {len(_ddls)}"

_convergidos, _drifts = [], []

for _sql in _ddls:
    _tabela = re.search(r"CREATE TABLE IF NOT EXISTS (\S+)", _sql).group(1)
    _esperado = dict(re.findall(r"^\s+([A-Za-z_]\w*)\s+(STRING|INT|BIGINT|DOUBLE|DATE|TIMESTAMP|BOOLEAN)\b", _sql, re.M))
    _sch, _tab = _tabela.split(".")
    if not spark.catalog.tableExists(_tabela):
        _drifts.append(f"{_tabela}: NAO EXISTE (o CREATE deveria te-la criado)")
        continue
    _atual = {r["column_name"]: r["data_type"] for r in spark.sql(
        f"SELECT column_name, data_type FROM workspace.information_schema.columns "
        f"WHERE table_schema = '{_sch}' AND table_name = '{_tab}'").collect()}
    _faltantes = {c: t for c, t in _esperado.items() if c not in _atual}
    for c, t in _faltantes.items():
        spark.sql(f"ALTER TABLE {_tabela} ADD COLUMN {c} {t}")
    _convergidos += [f"{_tabela}.{c} {t}" for c, t in _faltantes.items()]
    _tipos = {c: (_esperado[c], _atual[c]) for c in _esperado.keys() & _atual.keys()
              if _TIPO_UC[_esperado[c]] != _atual[c]}
    _extras = sorted(set(_atual) - set(_esperado))
    if _tipos:
        _drifts.append(f"{_tabela}: tipo divergente {_tipos}")
    if _extras:
        _drifts.append(f"{_tabela}: colunas fora do DDL {_extras}")

_cobertos = {re.search(r"CREATE TABLE IF NOT EXISTS (\S+)", s).group(1).split(".")[-1].lower() for s in _ddls}
for _schema in [SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_APOIO]:
    _no_uc = [r["tableName"].lower() for r in spark.sql(f"SHOW TABLES IN {_schema}").collect()]
    _fora = sorted(set(_no_uc) - _cobertos - {"base_unificada"})
    if _fora:
        _drifts.append(f"{_schema}: tabelas fora do DDL {_fora}")

print(f"🔍 Drift-check: {len(_ddls)} tabelas verificadas")
if _convergidos:
    print(f"🔧 Convergido (ALTER ADD COLUMN): {_convergidos}")
else:
    print("✅ Sem drift: todos os schemas conformes ao DDL")

if _drifts:
    raise RuntimeError("❌ Drift de schema não corrigível automaticamente:\n" + "\n".join(f"  - {d}" for d in _drifts))


# COMMAND ----------

# DBTITLE 1,CONFIRMAÇÃO FINAL
print("✅ DDL concluído\n")

print("=== Tabelas Bronze ===")
spark.sql(f"SHOW TABLES IN {SCHEMA_BRONZE}").show(truncate=False)

print("=== Tabelas Silver ===")
spark.sql(f"SHOW TABLES IN {SCHEMA_SILVER}").show(truncate=False)

print("=== Tabelas de Apoio ===")
spark.sql(f"SHOW TABLES IN {SCHEMA_APOIO}").show(truncate=False)