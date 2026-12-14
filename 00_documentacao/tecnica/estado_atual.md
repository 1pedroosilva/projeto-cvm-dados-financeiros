# Estado Atual do Projeto CVM

> **Última atualização:** 14/12/2026 (Frente DMPL concluída: bronze 107 → EDA_007 → silver 207 — 7 demonstrações DFP em escopo)  
> **Retrato do pipeline hoje — sem histórico, sem justificativas.**

---

## Jobs em Produção

| Job | Target | ID | Schedule | Pause | Notebooks Executados |
|-----|--------|-----|----------|-------|---------------------|
| **CVM - Verificação Diária Landing Zone** | dev | 348419458655416 | Diário 06:00 BRT | UNPAUSED | `05_apoio/004_verificacao_diaria_landing.py` |
| **CVM - Pipeline Completo Semanal** | dev | 890867014997453 | Segunda 07:00 BRT | UNPAUSED | `05_apoio/001_ddl_create_tables.py`<br>`05_apoio/099_ddl_table_comments.py`<br>`01_bronze/101..107_cvm_dfp_*.py`<br>`02_silver/201..207_cvm_dfp_*.py` |
| **[dev] Testes de Integração - Pipeline CVM** | dev | 987359705402401 | Manual (GitHub Actions) | — | `001_ddl` + 7 trilhos bronze→silver→validação (DRE, BPA, BPP, DFC, DVA, DRA, DMPL), `ANOS_OVERRIDE=2021` |
| **CVM - Transposição System Lakeflow** | dev | 811997971178175 | Diário 07:00 BRT | UNPAUSED | `05_apoio/001_ddl_create_tables.py`<br>`05_apoio/005_transposicao_system.py` |
| **CVM - Verificação Diária Landing Zone** | test | 770519249168919 | Diário 06:00 BRT | **PAUSED** | `05_apoio/004_verificacao_diaria_landing.py` |
| **CVM - Pipeline Completo Semanal** | test | 684250943587739 | Segunda 07:00 BRT | **PAUSED** | (mesma estrutura do dev) |
| **[test] Testes de Integração - Pipeline CVM** | test | 474378723473259 | Manual (GitHub Actions) | — | (mesma estrutura do dev) |
| **CVM - Transposição System Lakeflow** | test | 472054370560393 | Diário 07:00 BRT | **PAUSED** | (mesma estrutura do dev) |

> ✅ **Deploy realizado (14/12):** frente DMPL nos ymls (`job_pipeline_semanal.yml` com 16 tasks: DDL + 7 trilhos Bronze/Silver + 099; `job_testes_integracao.yml` com 22 tasks, trilho DMPL completo) e deployado em dev e test. Testes de integração em test: **22/22 SUCCESS** (run `779044635041356`, ano 2021 — contagens 107/207 batem com dev). `001_ddl` com convergência de schema (drift-check).

---

## Notebooks do Projeto

### 🟢 Em Produção (executados por jobs)

| Camada | Notebook | Função |
|--------|----------|--------|
| Bronze | `101_cvm_dfp_dre.py` | Ingestão DRE |
| Bronze | `102_cvm_dfp_bpa.py` | Ingestão BPA |
| Bronze | `103_cvm_dfp_bpp.py` | Ingestão BPP |
| Bronze | `104_cvm_dfp_dfc.py` | Ingestão DFC (união MD+MI) |
| Bronze | `105_cvm_dfp_dva.py` | Ingestão DVA |
| Bronze | `106_cvm_dfp_dra.py` | Ingestão DRA |
| Bronze | `107_cvm_dfp_dmpl.py` | Ingestão DMPL |
| Silver | `201_cvm_dfp_dre.py` | Transformação DRE |
| Silver | `202_cvm_dfp_bpa.py` | Transformação BPA |
| Silver | `203_cvm_dfp_bpp.py` | Transformação BPP |
| Silver | `204_cvm_dfp_dfc.py` | Transformação DFC |
| Silver | `205_cvm_dfp_dva.py` | Transformação DVA |
| Silver | `206_cvm_dfp_dra.py` | Transformação DRA (dedup com desempate VERSAO) |
| Silver | `207_cvm_dfp_dmpl.py` | Transformação DMPL (chave 5 colunas com COLUNA_DF) |
| Apoio | `001_ddl_create_tables.py` | DDL unificado (schemas + tabelas) + convergência de schema (drift-check) |
| Apoio | `004_verificacao_diaria_landing.py` | Download incremental CVM (HEAD + Last-Modified) |
| Apoio | `005_transposicao_system.py` | Transposição system.lakeflow → UC (MERGE diário) |
| Testes | `test_integracao_dre.py` | Validação E2E DRE Bronze→Silver |
| Testes | `test_integracao_bpa.py` | Validação E2E BPA Bronze→Silver |
| Testes | `test_integracao_bpp.py` | Validação E2E BPP Bronze→Silver |
| Testes | `test_integracao_dfc.py` | Validação E2E DFC Bronze→Silver |
| Testes | `test_integracao_dva.py` | Validação E2E DVA Bronze→Silver |
| Testes | `test_integracao_dra.py` | Validação E2E DRA Bronze→Silver |
| Testes | `test_integracao_dmpl.py` | Validação E2E DMPL Bronze→Silver |

---

### 🟡 Utilitários Manuais (executados sob demanda)

| Camada | Notebook | Função |
|--------|----------|--------|
| Apoio | `099_ddl_table_comments.py` | Adicionar COMMENT ON TABLE/COLUMN no catálogo UC |
| Exploração | `EDA_002_analise_bpa_silver.ipynb` | Análise exploratória BPA |
| Exploração | `EDA_003_analise_bpp_silver.ipynb` | Análise exploratória BPP |
| Exploração | `EDA_004_analise_dfc_silver.ipynb` | Análise exploratória DFC |
| Exploração | `EDA_005_analise_dva_bronze.ipynb` | EDA DVA bronze (convenção: bronze → EDA → silver) |
| Exploração | `EDA_006_analise_dra_bronze.ipynb` | EDA DRA bronze (descoberta do padrão VERSAO sistêmico) |
| Exploração | `EDA_007_analise_dmpl_bronze.ipynb` | EDA DMPL bronze (COLUNA_DF: componente do PL) |
| Exploração | `EDA_versao_retificacoes_silvers.ipynb` | EDA transversal: impacto das retificações VERSAO nas silvers |
| Exploração | `EDA_contagem_registros_pipeline.ipynb` | EDA transversal: ZIPs da landing × registros das tabelas |

---

### 📦 Histórico (não executado, mantido como registro)

| Camada | Notebook | Ex-Função | Formato |
|--------|----------|-----------|--------|
| Exploração | `EDA_001_analise_dre_silver.ipynb` | Análise exploratória DRE Silver (investigação original que motivou correções de escala e hierarquia) | `.ipynb` |

---

## Arquivos de Configuração

| Arquivo | Função |
|---------|--------|
| `05_apoio/config_parametros.py` | Parâmetros globais: anos, URLs, schemas UC, resolução de ambiente |
| `05_apoio/ambientes.json` | Mapeamento de ambientes (dev/test/prod) → prefixos de schema |
| `databricks.yml` | Bundle: targets (dev/test/prod), jobs, variáveis |
| `resources/jobs/*.yml` | Definições de jobs (verificacao_diaria, pipeline_semanal, testes_integracao) |
| `scripts/gen_dashboard.py` | Gera o `.lvdash.json` do dashboard de observabilidade por ambiente (substitui `{{SCHEMA_PREFIX}}` pelo prefixo do target) |
| `resources/dashboards/painel_observabilidade.lvdash.json.tpl` | Template versionado do dashboard Lakeview (4 páginas: Orquestração, Execução, Qualidade, Ingestão) |

---

## Estrutura de Dados (Unity Catalog)

### Schemas

| Ambiente | Bronze | Silver | Apoio |
|----------|--------|--------|-------|
| **dev** | `proj_cvm_dev_01_bronze` | `proj_cvm_dev_02_silver` | `proj_cvm_dev_05_apoio` |
| **test** | `proj_cvm_test_01_bronze` | `proj_cvm_test_02_silver` | `proj_cvm_test_05_apoio` |
| **prod** | `proj_cvm_prod_01_bronze` | `proj_cvm_prod_02_silver` | `proj_cvm_prod_05_apoio` |

### Tabelas

| Camada | Tabela | Descrição |
|--------|--------|-----------|
| Bronze | `101_dre_dfp` | DRE (raw) |
| Bronze | `102_bpa_dfp` | BPA (raw) |
| Bronze | `103_bpp_dfp` | BPP (raw) |
| Bronze | `104_dfc_dfp` | DFC MD+MI (raw) |
| Bronze | `105_dva_dfp` | DVA (raw) |
| Bronze | `106_dra_dfp` | DRA (raw) |
| Bronze | `107_dmpl_dfp` | DMPL (raw, com COLUNA_DF) |
| Silver | `201_dre_dfp` | DRE estruturado + hierarquia |
| Silver | `202_bpa_dfp` | BPA estruturado + hierarquia |
| Silver | `203_bpp_dfp` | BPP estruturado + hierarquia |
| Silver | `204_dfc_dfp` | DFC estruturado + METODO_DFC |
| Silver | `205_dva_dfp` | DVA estruturado + hierarquia |
| Silver | `206_dra_dfp` | DRA estruturado + hierarquia (desempate VERSAO) |
| Silver | `207_dmpl_dfp` | DMPL estruturado + COLUNA_DF na chave (desempate VERSAO) |
| Apoio | `controle_ingestao` | Registro de processamento (ano, status, timestamp) |
| Apoio | `observabilidade_jobs` | Rastreia runs de jobs (MERGE idempotente) |
| Apoio | `observabilidade_execucoes` | Métricas de execução por task/ano |
| Apoio | `observabilidade_guardrails` | Resultados de guardrails |
| Apoio | `observabilidade_runs` | Espelho UC de system.lakeflow.job_run_timeline (MERGE diário) |
| Apoio | `observabilidade_tasks` | Espelho UC de system.lakeflow.job_task_run_timeline (MERGE diário) |
| Apoio | `jobs_metadata` | Lookup: job_id → (job_name, ambiente) |
| Apoio | `base_unificada` (view) | JOIN observabilidade_execucoes + observabilidade_runs |

### Volume

* **Landing Zone:** `/Volumes/workspace/proj_cvm/landing/dfp/`  
  Compartilhado entre dev/test/prod (dados brutos CVM são imutáveis)

---

## CI/CD

| Workflow | Trigger | Função |
|----------|---------|--------|
| `.github/workflows/ci.yml` | Push/PR no `main` | Ruff lint + pytest (funções puras) |
| `.github/workflows/testes_integracao.yml` | Manual (workflow_dispatch) | Deploy bundle → Run job teste → Validação E2E |
| `.github/workflows/codeql.yml` | Push/PR + semanal | Code scanning Python |

---

**Histórico e decisões arquiteturais:** Ver [`evolucao_projeto.md`](../evolucao_projeto.md), [`arquitetura.md`](arquitetura.md).
