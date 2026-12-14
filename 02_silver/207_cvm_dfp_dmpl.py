# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentação
# MAGIC %md
# MAGIC # Transformação Silver - DMPL DFP CVM
# MAGIC
# MAGIC ## Objetivo
# MAGIC Transformar dados brutos de **Demonstração das Mutações do Patrimônio Líquido (DMPL)** das **Demonstrações Financeiras Padronizadas (DFP)** da CVM, movendo-os da camada **bronze** para a camada **silver**.
# MAGIC
# MAGIC ## Camada Silver - Princípios
# MAGIC A camada silver aplica:
# MAGIC * **Versionamento**: Window Function seleciona a submissão mais recente da Bronze (`ORDER BY _versao_ingestao DESC, VERSAO DESC` — desempate em cascata, decisão EDA_006/EDA transversal)
# MAGIC * **Limpeza**: remoção de nulls críticos, duplicados e inconsistências
# MAGIC * **Padronização**: tipos de dados corretos, formatos consistentes, **normalização de escala monetária**
# MAGIC * **Enriquecimento**: hierarquia de contas derivada de `CD_CONTA`
# MAGIC * **Guardrail**: Bronze vazia para o ano → SKIP (não marca SUCCESS, evita estado irrecuperável)
# MAGIC * **Detecção**: anos pendentes via `inicializar_anos_processar()` (sem HTTP para CVM)
# MAGIC * **Bifurcação por CARGA**: `completa` (ignora idempotência, reprocessa) vs `incremental` (idempotência via `controle_ingestao`)
# MAGIC * **Idempotência**: verificação em `controle_ingestao` por `fonte` + `ano` + `last_modified_cvm` + `status=SUCCESS` (ler de `_metadata.json`)
# MAGIC * **Guardrails**: Bronze vazia → SKIP; unicidade da chave de negócio (`CNPJ_CIA`, `DT_REFER`, `CD_CONTA`, `ORDEM_EXERC`, `COLUNA_DF` — alinhada com Window Function) → PARA; duplicatas divergentes intra-submissão → **WARN** (não bloqueia)
# MAGIC * **Observabilidade**: `registrar_observabilidade_execucao()` registra sucesso/falha por ano; `registrar_observabilidade_job()` atualiza o MERGE no nível do run (contexto do job capturado via `dbutils.widgets.get()`)
# MAGIC * **Processamento resiliente**: try/except por ano (falha isolada não interrompe demais)
# MAGIC
# MAGIC ## COLUNA_DF na Chave de Negócio (EDA_007, 14/12/2026)
# MAGIC A DMPL é a única fonte com a coluna `COLUNA_DF` — o **componente do PL** a que o valor pertence (Capital Social Integralizado, Reservas de Capital, Outros Resultados Abrangentes, Participação dos Não Controladores, Lucros ou Prejuízos Acumulados, Reservas de Lucro, Patrimônio Líquido, Patrimônio Líquido Consolidado). O CSV publica a matriz contas × colunas: cada `CD_CONTA` (mutação, plano 5.x) aparece uma vez por componente (12,46% dos registros cada).
# MAGIC
# MAGIC Com a chave de 4 colunas das demais silvers, 100% das chaves são múltiplas (1.025.916 excedentes). A chave de negócio da 207 é de **5 colunas**, incluindo `COLUNA_DF` (restam 1,03% de duplicatas de fonte).
# MAGIC
# MAGIC **NULL de COLUNA_DF**: 3.736 registros (0,32%, 17 empresas) vêm vazio na fonte. A Silver aplica `coalesce(COLUNA_DF, 'SEM COLUNA_DF')` ANTES da dedup — mantém a chave determinística (NULL nunca é igual a NULL em joins) e evita perda silenciosa na gold.
# MAGIC
# MAGIC ## Duplicatas e Guardrail WARN (EDA_007)
# MAGIC Das 11.388 chaves duplicadas por submissão, 11.287 são cópias idênticas (colapsadas pelo dedup) e **101 têm divergência real dentro da mesma submissão** (padrão valor real + cópias zeradas, como na DVA). Decisão do usuário (14/12/2026): o guardrail `duplicatas_divergentes_intra_versao` registra **WARN** na observabilidade e segue a carga — o dedup em cascata escolhe uma cópia. Divergência ENTRE submissões (VERSAO diferente) continua sendo retificação legítima.
# MAGIC
# MAGIC ## Normalização de Escala Monetária
# MAGIC A CVM publica valores em duas escalas:
# MAGIC * `MIL` — valor em milhares de reais (necessita multiplicação por 1000; 98,25% dos registros da DMPL — EDA_007)
# MAGIC * `UNIDADE` — valor já em reais
# MAGIC
# MAGIC A Silver normaliza `VL_CONTA` para **reais (unidade)** em todos os registros, preservando `ESCALA_MOEDA` para rastreabilidade. Isso garante que qualquer análise downstream compare valores em uma única escala.
# MAGIC
# MAGIC ## Enriquecimento Hierárquico de Contas
# MAGIC A DMPL usa plano próprio `5.x` (mutações do PL — NÃO são as contas 2.x do PL da BPP): **níveis 2 a 4, sem raiz de nível 1** — 7 contas nível 2 (5.01-5.07), 46 nível 3, 63 nível 4 (EDA_007). A Silver deriva:
# MAGIC * **`NIVEL_CONTA`**: nível hierárquico via `size(split(CD_CONTA, "[.]"))`
# MAGIC * **`CD_CONTA_PAI`**: conta pai — tudo antes do último `.` (NULL para nível 2, que é a raiz na DMPL)
# MAGIC * **`CD_CONTA_RAIZ`**: primeiro segmento antes do primeiro `.` (ex: `5.04.01` → `5`)
# MAGIC * **`TIPO_CONTA`**: `TOTALIZADORA` (até 2 níveis) ou `ANALITICA` (3+ níveis)
# MAGIC
# MAGIC **`DS_CONTA` é texto livre** da empresa (até 744 variantes por conta no nível 3): joins e filtros sempre por `CD_CONTA`.
# MAGIC
# MAGIC **Estrutura aditiva** validada na amostra (EDA_007): Capital + Res. Capital + Res. Lucro + LP Acum. + ORA = Patrimônio Líquido; PL + Participação dos Não Controladores = Patrimônio Líquido Consolidado.
# MAGIC
# MAGIC ## Estratégia de Gravação
# MAGIC **REPLACE WHERE**: Substituição atômica por período (`ANO = {ano}`) — Delta Lake garante operação all-or-nothing, eliminando janela de vulnerabilidade
# MAGIC
# MAGIC ## Fontes
# MAGIC * **Origem**: `{SCHEMA_BRONZE}.107_dmpl_dfp` — dados brutos ingeridos da CVM (notebook 107_cvm_dfp_dmpl)
# MAGIC * **Metadados**: `_metadata.json` da Landing Zone (`{VOLUME_LANDING_DFP}/{ano}/`) — `last_modified_cvm` para idempotência
# MAGIC * **Destino**: `{SCHEMA_SILVER}.207_dmpl_dfp` — dados limpos, padronizados e prontos para análise

# COMMAND ----------

# DBTITLE 1,CARREGAR CONFIGURAÇÕES
# MAGIC %run ../05_apoio/config_parametros

# COMMAND ----------

# DBTITLE 1,IMPORTS TRANSFORMAÇÕES
import sys, os

_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
_nb_path = _ctx.notebookPath().get()
_project_root = "/Workspace/" + "/".join(_nb_path.strip("/").split("/")[:-2])
sys.path.insert(0, os.path.join(_project_root, "05_apoio"))

from transformacoes_silver import normalizar_escala_monetaria, derivar_hierarquia_conta, deduplicar_por_versao

# COMMAND ----------

# DBTITLE 1,Inicializar Anos a Processar
# Captura explícita do retorno com guardrail de lista vazia
# CARGA=completa força todos os anos
ANOS_PROCESSAR = inicializar_anos_processar()

if not ANOS_PROCESSAR:
    raise ValueError("❌ ANOS_PROCESSAR vazio - nenhum ano para processar")

# COMMAND ----------

# DBTITLE 1,IMPORTS
from pyspark.sql.functions import col, to_date, year, quarter, month, current_timestamp, count, countDistinct, coalesce, lit
from pyspark.sql.types import DoubleType, IntegerType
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
logger.info("SILVER - DMPL (207) - Transformação DMPL")
logger.info("="*80)
logger.info(f"Anos a processar: {ANOS_PROCESSAR}")
logger.info(f"Total de anos: {len(ANOS_PROCESSAR)}")
logger.info("="*80)

# COMMAND ----------

# DBTITLE 1,ORQUESTRAÇÃO RESILIENTE
# Orquestração resiliente: try/except POR ano para isolamento de falhas
# Se um ano falhar, os demais continuam sendo processados

# ID unico da execucao (gerado no inicio do notebook, nao dentro de funcao)
# Passado como parametro para registrar_guardrail()
import uuid
id_execucao = str(uuid.uuid4())

anos_sucesso = []
anos_falha = []
_inicio_notebook = datetime.now()

for ano in ANOS_PROCESSAR:
    inicio = time.time()
    logger.info(f"\n{'='*80}")
    logger.info(f"[INÍCIO] Processando ano={ano}")
    logger.info("="*80)

    try:
        # Ler last_modified_cvm do _metadata.json para check de idempotência
        metadata_path = f"{VOLUME_LANDING_DFP}/{ano}/_metadata.json"
        with open(metadata_path, 'r') as f:
            metadata = json.load(f)
        last_modified_cvm = metadata.get('last_modified_cvm')

        # IDEMPOTÊNCIA (CARGA=incremental): skip se Bronze não mudou
        if CARGA != "completa":
            ja_processado = spark.sql(f"""
                SELECT COUNT(*) as count
                FROM {SCHEMA_APOIO}.controle_ingestao
                WHERE fonte = 'dmpl_silver'
                  AND ano = {ano}
                  AND last_modified_cvm = '{last_modified_cvm}'
                  AND status = 'SUCCESS'
            """).collect()[0]['count']

            if ja_processado > 0:
                logger.info(f"⏭️  [SKIP] Ano {ano} já processado para esta versão CVM")
                anos_sucesso.append(ano)
                continue

        # ETAPA 1: Filtro de versionamento (Window Function)
        logger.info("[1/4] Aplicando filtro de versionamento...")

        # COALESCE de COLUNA_DF (EDA_007, 14/12/2026): 3.736 registros (0,32%,
        # 17 empresas) vêm com COLUNA_DF vazio na fonte. O literal 'SEM COLUNA_DF'
        # mantém a chave de 5 colunas determinística (NULL nunca é igual a NULL
        # em joins) e evita perda silenciosa na gold. Aplicado ANTES da dedup
        # para que a Window Function e os guardrails usem o valor padronizado.
        df_bronze = spark.table(f"{SCHEMA_BRONZE}.107_dmpl_dfp") \
            .filter(year(col("DT_REFER")) == ano) \
            .withColumn("COLUNA_DF", coalesce(col("COLUNA_DF"), lit("SEM COLUNA_DF")))

        # GUARDRAIL: Verificar se Bronze tem dados reais para este ano
        count_bronze = df_bronze.count()
        if count_bronze == 0:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='bronze_vazia',
                tipo_check='empty_table',
                resultado='SKIP',
                etapa='silver',
                fonte='dmpl',
                ano=ano,
                esperado='>0',
                encontrado='0',
                detalhes=f'Bronze vazia para ano {ano}'
            )
            logger.warning(f"[SKIP] Bronze vazia para ano {ano} - pulando sem marcar SUCCESS")
            continue

        registrar_guardrail(
            id_execucao=id_execucao,
            nome_guardrail='bronze_vazia',
            tipo_check='empty_table',
            resultado='PASS',
            etapa='silver',
            fonte='dmpl',
            ano=ano,
            esperado='>0',
            encontrado=str(count_bronze),
            detalhes=f'Bronze com {count_bronze} registros para ano {ano}'
        )

        # GUARDRAIL (EDA_007): duplicatas divergentes DENTRO da mesma submissão
        # (mesma _versao_ingestao E mesma VERSAO com valores diferentes).
        # Divergência ENTRE submissões (VERSAO CVM diferente) é legítima — é a
        # retificação da empresa. A DMPL tem 101 chaves reais com cópias
        # divergentes (padrão valor real + cópias zeradas, como na DVA).
        # Decisão do usuário (14/12/2026): WARN — registra na observabilidade
        # e segue; o dedup em cascata escolhe uma cópia.
        df_duplicatas_div = df_bronze.groupBy(
            "CNPJ_CIA", "DT_REFER", "ORDEM_EXERC", "CD_CONTA", "COLUNA_DF",
            "_versao_ingestao", "VERSAO"
        ).agg(
            count("*").alias("qtd_copias"),
            countDistinct("VL_CONTA").alias("qtd_valores_distintos")
        ).filter((col("qtd_copias") > 1) & (col("qtd_valores_distintos") > 1))

        count_duplicatas_div = df_duplicatas_div.count()

        registrar_guardrail(
            id_execucao=id_execucao,
            nome_guardrail='duplicatas_divergentes_intra_versao',
            tipo_check='consistency',
            resultado='WARN' if count_duplicatas_div > 0 else 'PASS',
            etapa='silver',
            fonte='dmpl',
            ano=ano,
            registros_afetados=count_duplicatas_div,
            detalhes=f'{count_duplicatas_div} chaves com cópias divergentes na mesma submissão (mesma _versao_ingestao e VERSAO) — padrão real da fonte (EDA_007: 101 chaves no dataset), dedup escolhe uma cópia (decisão WARN 14/12/2026)'
        )
        if count_duplicatas_div > 0:
            logger.warning(f"[WARN] {count_duplicatas_div} chaves com cópias divergentes intra-submissão — dedup escolherá uma cópia (EDA_007)")

        # Dedup com desempate em cascata (decisão EDA_006, estendida à 207 pelo
        # EDA_007): ingestão mais recente (_versao_ingestao DESC) e, dentro dela,
        # submissão CVM mais recente (VERSAO DESC — a retificação sobrevive).
        # Chave de 5 colunas: COLUNA_DF entra (EDA_007 — com 4 colunas, 100% das
        # chaves são múltiplas, pois cada conta aparece nas 8 colunas do PL).
        df_versao_atual = deduplicar_por_versao(
            df_bronze,
            colunas_particao=["CNPJ_CIA", "DT_REFER", "CD_CONTA", "ORDEM_EXERC", "COLUNA_DF"],
            coluna_versao=["_versao_ingestao", col("VERSAO").cast(IntegerType())]
        )

        # GUARDRAIL: Unicidade da chave de negocio (alinhada com partitionBy da Window Function)
        chave_negocio = ["CNPJ_CIA", "DT_REFER", "CD_CONTA", "ORDEM_EXERC", "COLUNA_DF"]
        df_duplicatas = df_versao_atual.groupBy(*chave_negocio).count().filter("count > 1")
        count_duplicatas = df_duplicatas.count()

        if count_duplicatas > 0:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='unicidade_chave_negocio',
                tipo_check='uniqueness',
                resultado='FAIL',
                etapa='silver',
                fonte='dmpl',
                ano=ano,
                registros_afetados=count_duplicatas,
                detalhes=f'{count_duplicatas} chaves duplicadas em ({", ".join(chave_negocio)})'
            )
            raise ValueError(f"Unicidade violada: {count_duplicatas} chaves duplicadas")
        else:
            registrar_guardrail(
                id_execucao=id_execucao,
                nome_guardrail='unicidade_chave_negocio',
                tipo_check='uniqueness',
                resultado='PASS',
                etapa='silver',
                fonte='dmpl',
                ano=ano,
                registros_afetados=0,
                detalhes=f'Chave unica em ({", ".join(chave_negocio)})'
            )

        # ETAPA 2: Transformações (padronização, limpeza, enriquecimento)
        logger.info("[2/4] Aplicando transformações...")

        df_transformado = df_versao_atual \
            .withColumn("DT_REFER", to_date(col("DT_REFER"), "yyyy-MM-dd")) \
            .withColumn("DT_INI_EXERC", to_date(col("DT_INI_EXERC"), "yyyy-MM-dd")) \
            .withColumn("DT_FIM_EXERC", to_date(col("DT_FIM_EXERC"), "yyyy-MM-dd")) \
            .withColumn("VL_CONTA", col("VL_CONTA").cast(DoubleType())) \
            .withColumn("VERSAO", col("VERSAO").cast(IntegerType())) \
            .withColumn("CD_CVM", col("CD_CVM").cast(IntegerType())) \
            .filter(
                col("CNPJ_CIA").isNotNull() &
                col("DT_REFER").isNotNull() &
                col("CD_CONTA").isNotNull() &
                col("VL_CONTA").isNotNull()
            ) \
            .withColumn("ANO", year(col("DT_REFER"))) \
            .withColumn("TRIMESTRE", quarter(col("DT_REFER"))) \
            .withColumn("MES", month(col("DT_REFER"))) \
            .withColumn("DT_PROCESSAMENTO", current_timestamp()) \
            .withColumn("ST_CONTA_FIXA", col("ST_CONTA_FIXA"))

        # Normalização de escala monetária (extraída para 05_apoio/transformacoes_silver)
        df_transformado = normalizar_escala_monetaria(df_transformado)

        # Enriquecimento hierárquico (extraída para 05_apoio/transformacoes_silver)
        # DMPL: plano próprio 5.x, níveis 2-4, sem raiz de nível 1 — a função
        # funciona sem adaptação (EDA_007)
        df_transformado = derivar_hierarquia_conta(df_transformado)

        # PROJEÇÃO EXPLÍCITA: Garante que DataFrame corresponde ao schema Silver
        df_silver = df_transformado.select(
            "CNPJ_CIA",
            "DT_REFER",
            "VERSAO",
            "DENOM_CIA",
            "CD_CVM",
            "GRUPO_DFP",
            "MOEDA",
            "ESCALA_MOEDA",
            "ORDEM_EXERC",
            "DT_INI_EXERC",
            "DT_FIM_EXERC",
            "COLUNA_DF",
            "CD_CONTA",
            "DS_CONTA",
            "VL_CONTA",
            "ANO",
            "TRIMESTRE",
            "MES",
            "DT_PROCESSAMENTO",
            "ST_CONTA_FIXA",
            "NIVEL_CONTA",
            "CD_CONTA_PAI",
            "CD_CONTA_RAIZ",
            "TIPO_CONTA"
        )

        count_registros = df_silver.count()
        logger.info(f"[TRANSFORMAÇÃO] DataFrame Silver criado: {count_registros:,} registros")

        # ETAPA 3: REPLACE WHERE (substituição atômica por período)
        logger.info("[3/4] Gravando na tabela Silver...")

        df_silver.write \
            .format("delta") \
            .mode("overwrite") \
            .option("replaceWhere", f"ANO = {ano}") \
            .saveAsTable(f"{SCHEMA_SILVER}.207_dmpl_dfp")

        logger.info(f"[GRAVAÇÃO] ✓ Ano {ano} gravado com sucesso")

        # ETAPA 4: Atualizar tabela de controle
        logger.info("[4/4] Registrando processamento...")

        spark.sql(f"""
            INSERT INTO {SCHEMA_APOIO}.controle_ingestao
                (fonte, ano, arquivo, last_modified_cvm, versao_ingestao, ingest_ts, status, mensagem)
            VALUES (
                'dmpl_silver',
                {ano},
                '{SCHEMA_SILVER}.207_dmpl_dfp',
                '{last_modified_cvm}',
                1,
                current_timestamp(),
                'SUCCESS',
                NULL
            )
        """)

        duracao = time.time() - inicio
        anos_sucesso.append(ano)
        logger.info(f"[SUCESSO] ano={ano} | duração={duracao:.2f}s | registros={count_registros:,}")

        # Registrar observabilidade (Grupo B)
        registrar_observabilidade_execucao(
            id_execucao=id_execucao,
            etapa='silver',
            fonte='dmpl_silver',
            ano=ano,
            inicio_epoch=inicio,
            duracao_segundos=duracao,
            status='SUCCESS',
            registros_processados=count_registros
        )

    except Exception as e:
        duracao = time.time() - inicio
        anos_falha.append((ano, str(e)))
        logger.error(f"[FALHA] ano={ano} | duração={duracao:.2f}s | erro={str(e)}")

        # Registrar observabilidade (Grupo B)
        registrar_observabilidade_execucao(
            id_execucao=id_execucao,
            etapa='silver',
            fonte='dmpl_silver',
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
                    (fonte, ano, arquivo, last_modified_cvm, versao_ingestao, ingest_ts, status, mensagem)
                VALUES (
                    'dmpl_silver',
                    {ano},
                    '{SCHEMA_SILVER}.207_dmpl_dfp',
                    NULL,
                    NULL,
                    current_timestamp(),
                    'FAILED',
                    '{str(e).replace("'", "''")}'
                )
            """)
        except:
            pass  # Se falhar ao registrar, não interromper processamento

# COMMAND ----------

# DBTITLE 1,RELATÓRIO FINAL
# RELATÓRIO FINAL
logger.info(f"\n{'='*80}")
logger.info(f"SILVER DMPL - RELATÓRIO FINAL")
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