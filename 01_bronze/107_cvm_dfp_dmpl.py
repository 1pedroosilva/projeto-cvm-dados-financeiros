# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Documentação
# MAGIC %md
# MAGIC # Ingestão de Dados Financeiros - Demonstração das Mutações do Patrimônio Líquido
# MAGIC
# MAGIC ## Objetivo
# MAGIC Este notebook realiza a **ingestão de dados de Demonstração das Mutações do Patrimônio Líquido (DMPL) consolidada** de companhias abertas brasileiras, publicados pela Comissão de Valores Mobiliários (CVM) através das Demonstrações Financeiras Padronizadas (DFP).
# MAGIC
# MAGIC ## Fonte dos Dados
# MAGIC * **Órgão**: Comissão de Valores Mobiliários (CVM) - órgão regulador do mercado de capitais brasileiro
# MAGIC * **Portal**: Dados Abertos CVM
# MAGIC * **Documento**: Demonstrações Financeiras Padronizadas (DFP) - relatórios anuais obrigatórios
# MAGIC * **Demonstração específica**: Demonstração das Mutações do Patrimônio Líquido (DMPL) - evolução das contas do patrimônio líquido no exercício (capital social, reservas, ajustes de avaliação, dividendos e outros resultados abrangentes), consolidado
# MAGIC
# MAGIC ## Conteúdo
# MAGIC * Detecção automática de anos pendentes via `inicializar_anos_processar()` (sem HTTP para CVM)
# MAGIC * Bifurcação por CARGA: `completa` (APPEND + DELETE da versão antiga — invertido para atomicidade) vs `incremental` (idempotência via `controle_ingestao`)
# MAGIC * Extração de arquivo ZIP da Landing Zone em memória
# MAGIC * Guardrails: arquivo vazio → PARA, schema inválido → PARA, reconciliação de contagem pós-gravação → PARA
# MAGIC * Reconciliação em 4 pontos: extração→Spark, pós-validação de schema, pós-metadados técnicos, pós-gravação na tabela Delta
# MAGIC * Metadados técnicos adicionados: `_versao_ingestao`, `_last_modified_cvm`, `_ingest_ts`, `_source_file`
# MAGIC * Carga na camada bronze via APPEND-ONLY com versionamento (preserva histórico de todas as versões ingeridas)
# MAGIC * Idempotência: verificação em `controle_ingestao` por `fonte` + `ano` + `last_modified_cvm` + `status=SUCCESS`; versionamento incremental (`MAX(_versao_ingestao) + 1`) na tabela destino
# MAGIC * Observabilidade: `registrar_observabilidade_execucao()` registra sucesso/falha por ano; `registrar_observabilidade_job()` atualiza o MERGE no nivel do run (contexto do job capturado via `dbutils.widgets.get()`)
# MAGIC * Processamento resiliente: try/except por ano (falha isolada não interrompe demais)
# MAGIC
# MAGIC ## Fontes
# MAGIC * **Origem**: ZIP da Landing Zone (`{VOLUME_LANDING_DFP}/{ano}/dfp_cia_aberta_{ano}.zip`) — arquivo já baixado pelo notebook de verificação diária
# MAGIC * **Metadados**: `_metadata.json` na Landing Zone (`{VOLUME_LANDING_DFP}/{ano}/`) — `last_modified_cvm` para idempotência
# MAGIC * **Destino**: `{SCHEMA_BRONZE}.107_dmpl_dfp` — dados brutos com metadados técnicos, APPEND-ONLY
# MAGIC
# MAGIC ## Função
# MAGIC Camada **Bronze** - Ingestão bruta mantendo a estrutura original fornecida pela fonte oficial (CVM).

# COMMAND ----------

# DBTITLE 1,CARREGAR CONFIGURAÇÕES
# MAGIC %run ../05_apoio/config_parametros

# COMMAND ----------

# DBTITLE 1,Inicializar Anos a Processar
# Captura explícita do retorno com guardrail de lista vazia
# CARGA=completa força todos os anos
ANOS_PROCESSAR = inicializar_anos_processar()

if not ANOS_PROCESSAR:
    raise ValueError("❌ ANOS_PROCESSAR vazio - nenhum ano para processar")

# COMMAND ----------

# DBTITLE 1,IMPORTS
import zipfile
import io
import pandas as pd
from pyspark.sql.functions import current_timestamp, lit, year, col
import json
import logging
import time

# COMMAND ----------

# DBTITLE 1,CONFIGURAÇÃO E PARÂMETROS
# Configurar logging estruturado e exibir parâmetros do processamento
# Logging estruturado permite rastreabilidade completa da execução

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

logger.info("="*80)
logger.info("BRONZE - DMPL (107) - Demonstração das Mutações do Patrimônio Líquido")
logger.info("="*80)
logger.info(f"Anos a processar: {ANOS_PROCESSAR}")
logger.info(f"Landing Zone: {VOLUME_LANDING_DFP}")
logger.info(f"Total de anos: {len(ANOS_PROCESSAR)}")
logger.info("="*80)

# COMMAND ----------

# DBTITLE 1,ORQUESTRAÇÃO RESILIENTE
# Loop: Processar cada ano da lista ANOS_PROCESSAR
# Lê arquivo ZIP da Landing Zone (já baixado por 004_verificacao_diaria_landing)

# ID unico da execucao (gerado no inicio do notebook, nao dentro de funcao)
# Passado como parametro para registrar_guardrail()
import uuid
id_execucao = str(uuid.uuid4())

# Rastreamento de sucesso/falha
anos_sucesso = []
anos_falha = []
_inicio_notebook = datetime.now()

for ano in ANOS_PROCESSAR:
    inicio = time.time()
    logger.info(f"\n{'='*80}")
    logger.info(f"[INÍCIO] Processando ano={ano}")
    logger.info("="*80)
    
    try:
        # Caminhos
        ano_path = f"{VOLUME_LANDING_DFP}/{ano}"
        zip_path = f"{ano_path}/dfp_cia_aberta_{ano}.zip"
        metadata_path = f"{ano_path}/_metadata.json"
        
        # GUARDRAIL: Validação de pré-requisitos
        import os
        if not os.path.exists(zip_path):
            raise FileNotFoundError(f"Arquivo ZIP não encontrado: {zip_path}")
        if not os.path.exists(metadata_path):
            raise FileNotFoundError(f"Metadados não encontrados: {metadata_path}")

        # Ler metadados HTTP do arquivo
        with open(metadata_path, 'r') as f:
            metadata = json.load(f)

        last_modified_cvm = metadata.get('last_modified_cvm')

        # BIFURCAÇÃO POR CARGA
        if CARGA == "completa":
            # CARGA=completa: DELETE será feito APÓS o APPEND (não antes)
            # Motivo: DELETE+APPEND não é atômico; se compute falhar entre os dois,
            # a tabela fica com dados ausentes. Invertendo, o pior caso é dado
            # redundante temporário, que Silver corrige via Window Function.
            logger.info(f"[CARGA COMPLETA] Reprocessamento — DELETE da versão antiga será feito após APPEND")
        else:
            # CARGA=incremental: check de idempotência
            ja_processado = spark.sql(f"""
                SELECT COUNT(*) as count
                FROM {SCHEMA_APOIO}.controle_ingestao
                WHERE fonte = 'dmpl'
                  AND ano = {ano}
                  AND last_modified_cvm = '{last_modified_cvm}'
                  AND status = 'SUCCESS'
            """).collect()[0]['count']
            
            if ja_processado > 0:
                logger.info(f"⏭️  [SKIP] Ano {ano} já processado com esta versão CVM")
                anos_sucesso.append(ano)
                continue
        
        # Buscar próxima versão de ingestão para este ano
        versao_atual = spark.sql(f"""
            SELECT COALESCE(MAX(_versao_ingestao), 0) + 1 as proxima_versao
            FROM {SCHEMA_BRONZE}.107_dmpl_dfp
            WHERE year(DT_REFER) = {ano}
        """).collect()[0]['proxima_versao']
        
        logger.info(f"[METADADOS] Versão de ingestão: {versao_atual}")
        logger.info(f"[METADADOS] Last-Modified CVM: {last_modified_cvm}")

        # Ler ZIP diretamente da Landing Zone (Spark Connect compatível)
        # Não usa /tmp - lê direto do /Volumes/ path com open()
        with open(zip_path, 'rb') as f:
            zip_bytes = io.BytesIO(f.read())

        with zipfile.ZipFile(zip_bytes) as z:
            with z.open(f"dfp_cia_aberta_DMPL_con_{ano}.csv") as csv_file:
                df_pandas = pd.read_csv(csv_file, sep=";", encoding="ISO-8859-1")

        # GUARDRAIL: Arquivo vazio
        if len(df_pandas) == 0:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='arquivo_vazio',
                tipo_check='empty_file',
                resultado='FAIL',
                etapa='bronze',
                fonte='dmpl',
                ano=ano,
                detalhes=f'Arquivo CSV vazio: dfp_cia_aberta_DMPL_con_{ano}.csv'
            )
            raise ValueError(f"Arquivo CSV vazio: dfp_cia_aberta_DMPL_con_{ano}.csv")

        # RECONCILIAÇÃO: Contagem inicial
        count_extraido = len(df_pandas)
        logger.info(f"[EXTRAÇÃO] Registros extraídos: {count_extraido:,}")

        # TRANSFORMAÇÃO PARA SPARK COM VERSIONAMENTO
        df_raw = spark.createDataFrame(df_pandas)

        # RECONCILIAÇÃO: Validar conversão pandas → Spark
        count_spark = df_raw.count()
        logger.info(f"[RECONCILIAÇÃO] Extraído: {count_extraido:,} | Spark: {count_spark:,}")
        assert count_extraido == count_spark, f"❌ Perda na conversão: {count_extraido} → {count_spark}"

        # GUARDRAIL DE VALIDAÇÃO DE SCHEMA
        try:
            df_validado = validar_e_projetar_schema(
                df_raw,
                COLUNAS_ESSENCIAIS_DMPL,
                f"DMPL {ano}"
            )
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='schema_validation',
                tipo_check='schema_check',
                resultado='PASS',
                etapa='bronze',
                fonte='dmpl',
                ano=ano,
                detalhes=f'Schema validado com {len(COLUNAS_ESSENCIAIS_DMPL)} colunas essenciais'
            )
        except ValueError as schema_err:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='schema_validation',
                tipo_check='schema_check',
                resultado='FAIL',
                etapa='bronze',
                fonte='dmpl',
                ano=ano,
                detalhes=str(schema_err)[:2000]
            )
            raise

        # RECONCILIAÇÃO: Validar que schema não rejeitou registros
        count_validado = df_validado.count()
        logger.info(f"[RECONCILIAÇÃO] Pós-validação: {count_validado:,}")
        if count_validado < count_spark:
            logger.warning(f"⚠️  {count_spark - count_validado} registros rejeitados na validação")

        # ADICIONAR METADADOS TÉCNICOS
        df_bronze = df_validado \
            .withColumn("_versao_ingestao", lit(versao_atual)) \
            .withColumn("_last_modified_cvm", lit(last_modified_cvm)) \
            .withColumn("_ingest_ts", current_timestamp()) \
            .withColumn("_source_file", lit(f"dfp_cia_aberta_DMPL_con_{ano}.csv"))

        # RECONCILIAÇÃO: Confirmar volume antes de gravar
        count_gravar = df_bronze.count()
        logger.info(f"[RECONCILIAÇÃO] Registros a gravar: {count_gravar:,}")
        assert count_gravar == count_validado, f"❌ Perda após metadados: {count_validado} → {count_gravar}"

        # CARGA APPEND-ONLY NA BRONZE
        df_bronze.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(f"{SCHEMA_BRONZE}.107_dmpl_dfp")

        # CARGA=completa: DELETE da versão antiga APÓS o APPEND (invertido para atomicidade)
        # Se falhar, fica redundante — Silver resolve via Window Function
        if CARGA == "completa":
            spark.sql(f"""
                DELETE FROM {SCHEMA_BRONZE}.107_dmpl_dfp
                WHERE year(DT_REFER) = {ano}
                  AND _last_modified_cvm = '{last_modified_cvm}'
                  AND _versao_ingestao != {versao_atual}
            """)
            logger.info(f"[CARGA COMPLETA] Versão antiga (last_modified={last_modified_cvm}) removida pós-APPEND")

        # GUARDRAIL: Reconciliacao de contagem
        count_tabela = spark.table(f"{SCHEMA_BRONZE}.107_dmpl_dfp") \
            .filter(year(col("DT_REFER")) == ano) \
            .filter(col("_versao_ingestao") == versao_atual) \
            .count()

        if count_tabela != count_gravar:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='reconciliacao_contagem',
                tipo_check='row_count',
                resultado='FAIL',
                etapa='bronze',
                fonte='dmpl',
                ano=ano,
                esperado=str(count_gravar),
                encontrado=str(count_tabela),
                registros_afetados=abs(count_gravar - count_tabela),
                detalhes=f'Divergencia: gravados={count_gravar}, tabela={count_tabela}'
            )
            raise ValueError(f"Reconciliacao falhou: gravados={count_gravar}, tabela={count_tabela}")
        else:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='reconciliacao_contagem',
                tipo_check='row_count',
                resultado='PASS',
                etapa='bronze',
                fonte='dmpl',
                ano=ano,
                esperado=str(count_gravar),
                encontrado=str(count_tabela),
                detalhes=f'Contagem reconciliada: {count_gravar} registros'
            )

        logger.info(f"[GRAVAÇÃO] ✓ Ano {ano} gravado com sucesso (versão {versao_atual})")

        # Registrar ingestão na tabela de controle
        spark.sql(f"""
            INSERT INTO {SCHEMA_APOIO}.controle_ingestao
                (fonte, ano, arquivo, last_modified_cvm, versao_ingestao, ingest_ts, status, mensagem, id_execucao)
            VALUES (
                'dmpl',
                {ano},
                'dfp_cia_aberta_{ano}.zip',
                '{last_modified_cvm}',
                {versao_atual},
                current_timestamp(),
                'SUCCESS',
                NULL,
                '{id_execucao}'
            )
        """)

        duracao = time.time() - inicio
        anos_sucesso.append(ano)
        logger.info(f"[SUCESSO] ano={ano} | duração={duracao:.2f}s | registros={count_gravar:,}")
        
        # Registrar observabilidade (Grupo B)
        registrar_observabilidade_execucao(
            id_execucao=id_execucao,
            etapa='bronze',
            fonte='dmpl',
            ano=ano,
            inicio_epoch=inicio,
            duracao_segundos=duracao,
            status='SUCCESS',
            registros_processados=count_gravar,
        )
        
    except Exception as e:
        duracao = time.time() - inicio
        anos_falha.append((ano, str(e)))
        logger.error(f"[FALHA] ano={ano} | duração={duracao:.2f}s | erro={str(e)}")
        
        # Registrar observabilidade (Grupo B)
        registrar_observabilidade_execucao(
            id_execucao=id_execucao,
            etapa='bronze',
            fonte='dmpl',
            ano=ano,
            inicio_epoch=inicio,
            duracao_segundos=duracao,
            status='ERROR',
            tipo_erro=type(e).__name__,
            mensagem_erro=str(e)
        )
        
        # Registrar falha na tabela de controle
        try:
            spark.sql(f"""
                INSERT INTO {SCHEMA_APOIO}.controle_ingestao
                    (fonte, ano, arquivo, last_modified_cvm, versao_ingestao, ingest_ts, status, mensagem, id_execucao)
                VALUES (
                    'dmpl',
                    {ano},
                    'dfp_cia_aberta_{ano}.zip',
                    NULL,
                    NULL,
                    current_timestamp(),
                    'FAILED',
                    '{str(e).replace("'", "''")}',
                    '{id_execucao}'
                )
            """)
        except:
            pass  # Se falhar ao registrar, não interromper processamento

# COMMAND ----------

# DBTITLE 1,RELATÓRIO FINAL
# RELATÓRIO FINAL
logger.info(f"\n{'='*80}")
logger.info(f"BRONZE DMPL - RELATÓRIO FINAL")
logger.info("="*80)
logger.info(f"✓ Sucesso: {anos_sucesso}")
if anos_falha:
    logger.warning(f"❌ Falhas: {[ano for ano, _ in anos_falha]}")
    for ano, erro in anos_falha:
        logger.warning(f"   • Ano {ano}: {erro}")
else:
    logger.info("✓ Nenhuma falha")
logger.info("="*80)

# Registrar job na tabela de observabilidade (MERGE idempotente)
registrar_observabilidade_job(
    inicio_ts=_inicio_notebook,
    fim_ts=datetime.now(),
    status='ERROR' if anos_falha else 'SUCCESS',
)

# Garantir falha de job quando há períodos não processados
if anos_falha:
    anos_falhados = [ano for ano, _ in anos_falha]
    raise RuntimeError(f"Falha ao processar {len(anos_falha)} ano(s): {anos_falhados}")