# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,DOCUMENTAÇÃO
# MAGIC %md
# MAGIC # Documentação de Metadados - COMMENT ON TABLE/COLUMN
# MAGIC
# MAGIC ## Objetivo
# MAGIC Documentar tabelas e colunas do projeto no catálogo Unity Catalog via comandos `COMMENT ON`. Preenche metadados que aparecem na interface do Databricks, facilitando descoberta de dados, governança e onboarding de novos usuários.
# MAGIC
# MAGIC ## Abordagem
# MAGIC * **Metadados de tabela**: Descrição de propósito, origem, frequência, estratégia de processamento
# MAGIC * **Metadados de coluna**: Descrição de cada campo (significado de negócio, formato, origem)
# MAGIC * **Cobertura**: Todas as tabelas Bronze e Silver (DRE, BPA, BPP, DFC, DVA, DRA e DMPL)
# MAGIC
# MAGIC ## Estrutura
# MAGIC Para cada tabela:
# MAGIC 1. `COMMENT ON TABLE` com:
# MAGIC    - Demonstração financeira (DRE/BPA)
# MAGIC    - Origem dos dados (portal CVM, estrutura original)
# MAGIC    - Transformações aplicadas (para Silver)
# MAGIC    - Frequência e estratégia de gravação
# MAGIC 2. Loop de `COMMENT ON COLUMN` para cada campo:
# MAGIC    - Colunas de negócio (CNPJ_CIA, DT_REFER, VL_CONTA, etc.)
# MAGIC    - Colunas técnicas (_versao_ingestao, _last_modified_cvm, etc.)
# MAGIC
# MAGIC ## Benefícios
# MAGIC * **Self-service**: Analistas entendem tabelas sem precisar consultar documentação externa
# MAGIC * **Governança**: Metadados visíveis no Unity Catalog Explorer para auditoria
# MAGIC * **Descoberta**: Busca por descrições no catálogo ajuda a encontrar dados relevantes
# MAGIC
# MAGIC ## Função
# MAGIC Script de apoio - Governança e documentação de dados

# COMMAND ----------

# DBTITLE 1,CARREGAR CONFIG
# MAGIC %run ./config_parametros

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 101_dre_dfp
# Documentação da tabela bronze
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.101_dre_dfp IS 
'Demonstração do Resultado do Exercício (DRE) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Versão do documento (ex: Original, Reapresentação)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (formato: YYYY-MM-DD)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Receita de Venda de Bens e/ou Serviços)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.101_dre_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 201_dre_dfp
# Documentação da tabela silver
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.201_dre_dfp IS 
'Demonstração do Resultado do Exercício (DRE) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Padronização de CNPJ, (3) Remoção de duplicados, 
(4) Tratamento de nulls críticos, (5) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.101_dre_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (apenas dígitos, sem formatação)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Versão do documento (ex: Original, Reapresentação)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (tipo DATE)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Receita de Venda de Bens e/ou Serviços)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento para MERGE incremental eficiente'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4) - Facilita análises trimestrais'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12) - Facilita análises mensais'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP) - Rastreabilidade de quando o dado foi processado')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.201_dre_dfp.{col} IS '{desc}'")

print("✅ Tabela silver documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 102_bpa_dfp
# Documentação da tabela bronze BPA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.102_bpa_dfp IS 
'Balanço Patrimonial Ativo (BPA) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze BPA
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Versão do documento (ex: Original, Reapresentação)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Ativo Total, Ativo Circulante)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.102_bpa_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 102_bpa_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 202_bpa_dfp
# Documentação da tabela silver BPA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.202_bpa_dfp IS 
'Balanço Patrimonial Ativo (BPA) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Padronização de CNPJ, (3) Remoção de duplicados, 
(4) Tratamento de nulls críticos, (5) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.102_bpa_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver BPA
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (apenas dígitos, sem formatação)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Versão do documento (tipo INT)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Ativo Total, Ativo Circulante)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.202_bpa_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 202_bpa_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 103_bpp_dfp
# Documentação da tabela bronze BPP
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.103_bpp_dfp IS 
'Balanço Patrimonial Passivo (BPP) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze BPP
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Versão do documento (ex: Original, Reapresentação)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Passivo Total, Passivo Circulante, Patrimônio Líquido)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.103_bpp_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 103_bpp_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 203_bpp_dfp
# Documentação da tabela silver BPP
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.203_bpp_dfp IS 
'Balanço Patrimonial Passivo (BPP) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Padronização de CNPJ, (3) Remoção de duplicados, 
(4) Tratamento de nulls críticos, (5) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.103_bpp_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver BPP
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (apenas dígitos, sem formatação)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Versão do documento (tipo INT)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (ex: Passivo Total, Passivo Circulante, Patrimônio Líquido)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.203_bpp_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 203_bpp_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 104_dfc_dfp
# Documentação da tabela bronze DFC
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.104_dfc_dfp IS 
'Demonstração do Fluxo de Caixa (DFC) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Une as variantes MD (método direto) e MI (método indireto) do arquivo _con em uma tabela única, mantendo a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze DFC
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Versão do documento (ex: Original, Reapresentação)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidado - Demonstração do Fluxo de Caixa (Método Direto/Indireto))'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (formato: YYYY-MM-DD)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil conforme estrutura da DFC'),
    ('VL_CONTA', 'Valor da conta contábil (string, cast aplicado por variante MD/MI na extração)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.104_dfc_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 104_dfc_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 204_dfc_dfp
# Documentação da tabela silver DFC
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.204_dfc_dfp IS 
'Demonstração do Fluxo de Caixa (DFC) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Padronização de CNPJ, (3) Remoção de duplicados (chave de deduplicação inclui METODO_DFC), 
(4) Tratamento de nulls críticos, (5) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES) e hierárquicas de conta (NIVEL_CONTA, CD_CONTA_PAI, CD_CONTA_RAIZ, TIPO_CONTA), 
(6) Derivação de METODO_DFC a partir de GRUPO_DFP. 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.104_dfc_dfp | Particionamento: ANO'
""")

# Documentação das colunas silver DFC
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (apenas dígitos, sem formatação)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Versão do documento (tipo INT)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidado - Demonstração do Fluxo de Caixa (Método Direto/Indireto))'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚNICO, PENULTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (tipo DATE)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil conforme estrutura da DFC'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N)'),
    ('NIVEL_CONTA', 'Nível hierárquico da conta na árvore contábil (tipo INT)'),
    ('CD_CONTA_PAI', 'Código da conta imediatamente superior na hierarquia'),
    ('CD_CONTA_RAIZ', 'Código da conta raiz do agrupamento hierárquico'),
    ('TIPO_CONTA', 'Classificação da conta na hierarquia (ANALITICA / TOTALIZADORA)'),
    ('METODO_DFC', 'Método de apuração do fluxo de caixa, derivado de GRUPO_DFP (METODO_DIRETO / METODO_INDIRETO)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.204_dfc_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 204_dfc_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 105_dva_dfp
# Documentação da tabela bronze DVA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.105_dva_dfp IS 
'Demonstração do Valor Adicionado (DVA) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Número da submissão do documento na CVM (1 = original; 2+ = retificações acumuladas no próprio arquivo)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (formato: YYYY-MM-DD)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.105_dva_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 105_dva_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 205_dva_dfp
# Documentação da tabela silver DVA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.205_dva_dfp IS 
'Demonstração do Valor Adicionado (DVA) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Deduplicação por chave de negócio (CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC) 
com desempate por versão, (3) Tratamento de nulls críticos, (4) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES) e hierárquicas 
(NIVEL_CONTA, CD_CONTA_PAI, CD_CONTA_RAIZ, TIPO_CONTA), (5) Normalização de escala monetária (MIL → reais). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.105_dva_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Número da submissão na CVM (tipo INT); a silver retém a mais alta por chave'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala original da fonte (preservada para rastreabilidade; VL_CONTA já normalizado para reais)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (tipo DATE)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa - joins e filtros por CD_CONTA)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE, em reais - escala MIL normalizada ×1000)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)'),
    ('ST_CONTA_FIXA', 'Conta fixa da estrutura padrão (S/N)'),
    ('NIVEL_CONTA', 'Nível hierárquico derivado de CD_CONTA (níveis 2-5 na DVA, sem raiz de nível 1)'),
    ('CD_CONTA_PAI', 'Conta pai derivada (NULL para nível 2 = raiz na DVA)'),
    ('CD_CONTA_RAIZ', 'Primeiro segmento de CD_CONTA antes do primeiro ponto'),
    ('TIPO_CONTA', 'TOTALIZADORA (nível ≤2) ou ANALITICA (nível >2)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.205_dva_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 205_dva_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 106_dra_dfp
# Documentação da tabela bronze DRA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.106_dra_dfp IS 
'Demonstração do Resultado Abrangente (DRA) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Número da submissão do documento na CVM (1 = original; 2+ = retificações acumuladas no próprio arquivo)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (formato: YYYY-MM-DD)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.106_dra_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 106_dra_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 206_dra_dfp
# Documentação da tabela silver DRA
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.206_dra_dfp IS 
'Demonstração do Resultado Abrangente (DRA) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Deduplicação por chave de negócio (CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC) 
com desempate em cascata (_versao_ingestao DESC, VERSAO DESC - a retificação substitui o relatório original, decisão EDA_006), 
(3) Tratamento de nulls críticos, (4) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES) e hierárquicas 
(NIVEL_CONTA, CD_CONTA_PAI, CD_CONTA_RAIZ, TIPO_CONTA), (5) Normalização de escala monetária (MIL → reais). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.106_dra_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Número da submissão na CVM (tipo INT); a silver retém a mais alta por chave - retificação substitui o original'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala original da fonte (preservada para rastreabilidade; VL_CONTA já normalizado para reais)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (tipo DATE)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('CD_CONTA', 'Código da conta contábil (estrutura hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa - joins e filtros por CD_CONTA)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE, em reais - escala MIL normalizada ×1000)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)'),
    ('ST_CONTA_FIXA', 'Conta fixa da estrutura padrão (S/N)'),
    ('NIVEL_CONTA', 'Nível hierárquico derivado de CD_CONTA (níveis 2-4 na DRA, sem raiz de nível 1)'),
    ('CD_CONTA_PAI', 'Conta pai derivada (NULL para nível 2 = raiz na DRA)'),
    ('CD_CONTA_RAIZ', 'Primeiro segmento de CD_CONTA antes do primeiro ponto'),
    ('TIPO_CONTA', 'TOTALIZADORA (nível ≤2) ou ANALITICA (nível >2)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.206_dra_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 206_dra_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA BRONZE - 107_dmpl_dfp
# Documentação da tabela bronze DMPL
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_BRONZE}.107_dmpl_dfp IS 
'Demonstração das Mutações do Patrimônio Líquido (DMPL) - Dados brutos extraídos do portal de Dados Abertos da CVM. 
Único demonstrativo com a coluna COLUNA_DF, que identifica o componente do patrimônio líquido de cada linha (EDA_007). 
Mantém a estrutura original dos arquivos DFP (Demonstrações Financeiras Padronizadas) publicados pelas companhias abertas brasileiras.
Frequência: Anual | Fonte: Portal CVM | Processamento: APPEND incremental (com versionamento) | Metadados: _versao_ingestao, _last_modified_cvm, _ingest_ts, _source_file'
""")

# Documentação das colunas bronze
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (formato: YYYY-MM-DD)'),
    ('VERSAO', 'Número da submissão do documento na CVM (1 = original; 2+ = retificações acumuladas no próprio arquivo)'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (identificador único na CVM)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala de valores (ex: UNIDADE, MIL, MILHAO)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (formato: YYYY-MM-DD)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (formato: YYYY-MM-DD)'),
    ('COLUNA_DF', 'Componente do patrimônio líquido que a linha representa (ex: Capital Social Integralizado, Reservas de Lucro, Patrimônio Líquido Consolidado) - coluna exclusiva da DMPL, preenchida em 99,7% dos registros (EDA_007)'),
    ('CD_CONTA', 'Código da conta contábil (plano próprio da DMPL, estrutura 5.x hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa)'),
    ('VL_CONTA', 'Valor da conta contábil (string conforme extraído da CVM)'),
    ('ST_CONTA_FIXA', 'Indica se a conta é fixa (S/N) - controla se a conta aparece sempre na estrutura padrão'),
    ('_versao_ingestao', 'Versão da ingestão (incrementa a cada nova carga do mesmo arquivo)'),
    ('_last_modified_cvm', 'Last-Modified header do arquivo na CVM (usado para detectar atualizações)'),
    ('_ingest_ts', 'Timestamp de ingestão dos dados (metadado técnico)'),
    ('_source_file', 'Nome do arquivo de origem da CVM (metadado técnico)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_BRONZE}.107_dmpl_dfp.{col} IS '{desc}'")

print("✅ Tabela bronze 107_dmpl_dfp documentada")

# COMMAND ----------

# DBTITLE 1,DOCUMENTAÇÃO DA TABELA SILVER - 207_dmpl_dfp
# Documentação da tabela silver DMPL
spark.sql(f"""
COMMENT ON TABLE {SCHEMA_SILVER}.207_dmpl_dfp IS 
'Demonstração das Mutações do Patrimônio Líquido (DMPL) - Dados transformados e enriquecidos. 
Transformações aplicadas: (1) Conversão de tipos de dados, (2) Deduplicação por chave de negócio (CNPJ_CIA, DT_REFER, COLUNA_DF, CD_CONTA, ORDEM_EXERC) 
com desempate em cascata (_versao_ingestao DESC, VERSAO DESC - a retificação substitui o relatório original, decisão EDA_007) e 
coalesce de COLUNA_DF nula em SEM COLUNA_DF antes da deduplicação (chave determinística), 
(3) Tratamento de nulls críticos, (4) Enriquecimento com colunas temporais (ANO, TRIMESTRE, MES) e hierárquicas 
(NIVEL_CONTA, CD_CONTA_PAI, CD_CONTA_RAIZ, TIPO_CONTA), (5) Normalização de escala monetária (MIL → reais). 
Qualidade: Dados limpos e prontos para análise | Origem: {SCHEMA_BRONZE}.107_dmpl_dfp | Processamento: REPLACE WHERE (substituição atômica por período) | Particionamento: ANO'
""")

# Documentação das colunas silver
for col, desc in [
    ('CNPJ_CIA', 'CNPJ da companhia (formato: XX.XXX.XXX/XXXX-XX)'),
    ('DT_REFER', 'Data de referência do documento (tipo DATE)'),
    ('VERSAO', 'Número da submissão na CVM (tipo INT); a silver retém a mais alta por chave - retificação substitui o original'),
    ('DENOM_CIA', 'Denominação social da companhia (razão social)'),
    ('CD_CVM', 'Código CVM da companhia (tipo INT)'),
    ('GRUPO_DFP', 'Grupo da demonstração (ex: DF Consolidadas, DF Individuais)'),
    ('MOEDA', 'Moeda utilizada na demonstração (ex: REAL)'),
    ('ESCALA_MOEDA', 'Escala original da fonte (preservada para rastreabilidade; VL_CONTA já normalizado para reais)'),
    ('ORDEM_EXERC', 'Ordem do exercício (ex: ÚLTIMO, PENÚLTIMO)'),
    ('DT_INI_EXERC', 'Data de início do exercício fiscal (tipo DATE)'),
    ('DT_FIM_EXERC', 'Data de fim do exercício fiscal (tipo DATE)'),
    ('COLUNA_DF', 'Componente do patrimônio líquido da linha; nulos da bronze normalizados em SEM COLUNA_DF (coalesce) - integra a chave de deduplicação (EDA_007)'),
    ('CD_CONTA', 'Código da conta contábil (plano próprio da DMPL, estrutura 5.x hierárquica com pontos)'),
    ('DS_CONTA', 'Descrição da conta contábil (texto livre da empresa - joins e filtros por CD_CONTA)'),
    ('VL_CONTA', 'Valor da conta contábil (tipo DOUBLE, em reais - escala MIL normalizada ×1000)'),
    ('ANO', 'Ano extraído de DT_REFER (tipo INT) - Coluna de particionamento'),
    ('TRIMESTRE', 'Trimestre extraído de DT_REFER (tipo INT, valores: 1-4)'),
    ('MES', 'Mês extraído de DT_REFER (tipo INT, valores: 1-12)'),
    ('DT_PROCESSAMENTO', 'Timestamp de processamento da transformação (tipo TIMESTAMP)'),
    ('ST_CONTA_FIXA', 'Conta fixa da estrutura padrão (S/N)'),
    ('NIVEL_CONTA', 'Nível hierárquico derivado de CD_CONTA (níveis 2-4 na DMPL, sem raiz de nível 1)'),
    ('CD_CONTA_PAI', 'Conta pai derivada (NULL para nível 2 = raiz na DMPL)'),
    ('CD_CONTA_RAIZ', 'Primeiro segmento de CD_CONTA antes do primeiro ponto'),
    ('TIPO_CONTA', 'TOTALIZADORA (nível ≤2) ou ANALITICA (nível >2)')
]:
    spark.sql(f"COMMENT ON COLUMN {SCHEMA_SILVER}.207_dmpl_dfp.{col} IS '{desc}'")

print("✅ Tabela silver 207_dmpl_dfp documentada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## APOIO - jobs_metadata

# COMMAND ----------

# df_jobs_metadata: Lookup job_id → (job_name, ambiente)
# Documentação da tabela de metadados de jobs

spark.sql(f"""
COMMENT ON TABLE {SCHEMA_APOIO}.jobs_metadata IS 
'Lookup: job_id → (job_name, ambiente). Enriquece observabilidade_runs via JOIN. 
Populada via MERGE idempotente a partir de system.lakeflow (jobs + job_run_timeline). 
job_name limpo (sem prefixo de deploy), filtrado por ambiente. 
Atualização: A cada run do job (célula no notebook 001_ddl_create_tables).'
""")

# Documentação das colunas
for col, desc in [
    ('job_id', 'ID do job no Databricks (BIGINT, chave primária)'),
    ('job_name', 'Nome do job com prefixo de deploy do ambiente (ex: "[dev 1pedro_osilva] CVM - Pipeline Completo Semanal")'),
    ('ambiente', 'Ambiente do job (dev, test, ci) extraído da tag'),
    ('ativo', 'Indica se o job tem runs recentes (pós-29/09/2026)'),
    ('atualizado_em', 'Timestamp da última atualização do registro via MERGE'),
]:
    spark.sql(f"""
    COMMENT ON COLUMN {SCHEMA_APOIO}.jobs_metadata.{col} IS '{desc}'
    """)