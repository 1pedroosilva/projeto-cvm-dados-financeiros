# Evolução do Projeto CVM

## Propósito deste Documento

Registro cronológico de decisões arquiteturais e aprendizados técnicos do projeto:
* Histórico de sessões de desenvolvimento
* Contexto e motivação de cada implementação
* Aprendizados técnicos não-óbvios acumulados

**Template de sessão** (máximo 25 linhas):
1. **Contexto**: 2-3 frases (o que motivou?)
2. **Decisão**: Bullet com escolha + 1 frase de justificativa
3. **Implementado**: Lista objetiva (3-5 itens)
4. **Key Insight**: 1 aprendizado realmente importante



---

## 14/12/2026 - Orquestração Completa e Convergência de Schema (Drift-Check)

### Contexto
A frente DMPL (bronze 107, silver 207, testes) estava construída e validada em dev, mas fora dos jobs do bundle: `job_pipeline_semanal.yml` sem 107/207, `job_testes_integracao.yml` sem o trilho DMPL, ambiente test sem as tabelas. O 099 (comentários UC) rodava só manualmente.

### Decisões
* **099 entra no pipeline semanal**: é idempotente (só `ALTER ... SET COMMENT`), rodando após o DDL mantém o UC documentado sem intervenção manual a cada fonte nova.
* **Convergência de schema no 001_ddl (drift-check)**: `CREATE IF NOT EXISTS` não atualiza tabelas antigas — a 001 compara cada tabela do DDL com o schema real do UC: coluna faltante → `ALTER ADD COLUMN` automático (aditivo, sem risco); tipo divergente, coluna fora do DDL ou tabela fora do DDL → **PARA** com relatório. Substituição de tabela nunca é automática (DROP seria decisão consciente): em dev, `controle_ingestao` sem histórico quebraria a idempotência e a bronze tem 1M+ linhas.

### Implementado
* `job_pipeline_semanal.yml`: 16 tasks (DDL + 7 trilhos Bronze/Silver + `ddl_table_comments`); `job_testes_integracao.yml`: 22 tasks (trilho DMPL completo, fail-fast após DRA). `bundle validate` + `bundle deploy` em dev e test (execução do usuário).
* Ambiente test: `controle_ingestao` convergido manualmente (faltavam `bytes_arquivo`, `id_execucao` — divergência detectada em run E2E; dev tinha as colunas, test não).
* 001_ddl refatorado: cada CREATE vira variável `DDL_*` (21 tabelas) e célula nova de convergência compara com `information_schema`.
* Run de testes em test: **22/22 SUCCESS** (run `779044635041356`); contagens 107/207 em test batem com dev (bronze 2021: 224.914; silver 224.410).

### Key Insight
O drift de schema silencioso é um verde falso estrutural: `CREATE IF NOT EXISTS` passa verde com tabela antiga e a falha só explode na task que insere na coluna nova — longe da causa. Guardrail estrutural no DDL converte o drift em falha **no lugar certo** (criação) e corrige sozinho o que é seguro. Detalhe de plataforma: `information_schema.columns` retorna tipos em MAIÚSCULAS com BIGINT como `LONG` — comparar DDL vs catálogo exige normalização explícita (o próprio drift-check pegou o bug do mapa de tipos na primeira execução).

---

## 13-14/12/2026 - Ampliação de Escopo: DMPL (Demonstração das Mutações do Patrimônio Líquido)

### Contexto
Sétima e última frente DFP (sequência acordada: DFC → DVA/DRA → DMPL). Único demonstrativo com coluna extra na fonte: `COLUNA_DF`.

### Decisões
* **Chave de negócio com 5 colunas (acrescenta `COLUNA_DF`)** -> a chave de 4 colunas é inviável (a mesma conta aparece uma vez por componente do PL; 100% das chaves de 4 colunas são múltiplas)
* **Coalesce de `COLUNA_DF` nula em `SEM COLUNA_DF` antes da dedup** -> 0,32% de NULLs (3.736 registros); chave determinística em vez de NULL quebrando o agrupamento
* **Guardrail intra-submissão em WARN (estilo 205, não FAIL da 206)** -> 101 chaves com cópias divergentes reais (padrão valor real + cópias zeradas, como na DVA)
* **Desempate em cascata por construção** -> herdado da correção retroativa de 30/11 (201-206); sem decisão nova

### Implementado
* Bronze 107 (1.169.912 registros, 6/6 anos), EDA_007 (COLUNA_DF = 8 componentes do PL, cada um em 12,46% dos registros; plano de contas próprio 5.x), silver 207 (1.155.652 registros = exatamente as chaves únicas de 5 colunas; WARN em 101 chaves como previsto), `test_integracao_dmpl` (6/6), comentários UC (099), DDLs 107/207, config com `dmpl`/`dmpl_silver` (14ª fonte)

### Key Insight
`COLUNA_DF` parecia metadado opcional (99,7% preenchida), mas é a coluna que sustenta a unicidade da tabela: sem ela a DMPL não tem chave de negócio. A hipótese inicial (saldo anterior vs. exercício) foi refutada pelo EDA — são os componentes do PL, cada linha da mesma conta é um componente distinto. Descobrir o papel semântico de uma coluna exclusiva de uma fonte ANTES de definir a chave da silver.

---

## 29-30/11/2026 - Ampliação de Escopo: DRA (Demonstração do Resultado Abrangente)

### Contexto
Sexta frente (última antes da DMPL). EDA_006 sobre a bronze 106, seguindo a convenção confirmada na DVA: EDA entre bronze e silver.

### Decisões
* **Desempate VERSAO em cascata no dedup (`_versao_ingestao DESC, VERSAO DESC`)** -> EDA_006 descobriu que a VERSAO interna da CVM numera retificações acumuladas no próprio arquivo (padrão sistêmico das 6 fontes DFP, sincronizado por pacote — até 5 submissões/empresa/ano). Sem desempate, a silver escolheria arbitrariamente entre relatório original e retificado
* **Guardrail de divergência intra-submissão com FAIL (vs WARN na 205)** -> fotografia do dado (283 chaves duplicadas, todas cópias exatas) não é lei da fonte; agrupado por chave + `_versao_ingestao` + VERSAO para não falsear FAIL em retificações legítimas (divergência ENTRE submissões é a retificação em si)
* **`deduplicar_por_versao` aceita lista de critérios** -> extensão retrocompatível (201-205 continuam passando string, comportamento idêntico)

### Implementado
* Bronze 106 (34.272 registros, 6/6 anos), EDA_006 (34.272 × 539 empresas × 43 contas), silver 206 (33.925 registros: 333 cópias exatas + ~14 retificações colapsadas), `test_integracao_dra` + tasks no job de testes, comentários UC (099), DDL 206, config com `dra_silver` (12ª fonte — evita o bug de fallback que a DVA teve)

### Key Insight
A distinção `_versao_ingestao` (interna, tratada desde a 201) × VERSAO (CVM, nunca tratada) era invisível porque os EDAs 001-005 nunca analisaram a coluna da CVM. O comparativo do EDA_006 mostrou 5/5/5/4/3/1 versões idênticas nas 6 bronzes: as silvers 201-205 colapsam arbitrariamente entre submissões internas — correção retroativa registrada como frente separada (mais impactada: BPP, até 244.656 registros retificados/ano).

---

## 29/11/2026 - Ampliação de Escopo: DVA (Demonstração do Valor Adicionado)

### Contexto
Quinto demonstrativo em escopo (sequência acordada: DFC → DVA/DRA → DMPL). Convenção de EDA confirmada nesta frente: para fonte nova, o EDA nasce entre bronze e silver, sobre a bronze.

### Decisões
* **EDA sobre a bronze, antes da silver** -> decisões de dedup/hierarquia/escala nascem de evidência (EDA_005), não de intuição
* **Guardrail `duplicatas_divergentes_intra_versao` em WARN** -> 32 chaves com cópias divergentes na mesma versão (padrão: duas com valor real, uma zerada); grava mesmo assim, sinalizado
* **Hierarquia sem raiz de nível 1 (níveis 2-5)** -> derivação padrão funciona sem adaptação; `CD_CONTA_PAI` NULL no nível 2

### Implementado
* Bronze 105 (205.813 registros, 6/6 anos), EDA_005, silver 205 (203.345 registros), `test_integracao_dva` + tasks no job de testes, comentários UC (099) adicionados em 30/11 junto com os da DRA

### Key Insight
A correção mais valiosa foi um bug de configuração: a detecção de anos da `dva_silver` faltava em `FONTE_TABELA_DESTINO`/`fontes_config` — a primeira execução caiu no fallback `[2026]` e quase processou só o ano parcial. Ao adicionar uma fonte silver nova, a fonte de detecção entra JUNTO com a tabela no mesmo commit.

---

## 03-15/11/2026 - Ampliação de Escopo: DFC (Demonstração do Fluxo de Caixa)

### Contexto
O pipeline cobria DRE, BPA e BPP. A DFC é o quarto demonstrativo em escopo (sequência acordada: DVA/DRA depois, DMPL por último). Diferente dos demais, a CVM publica a DFC em dois arquivos por ano (método direto e método indireto).

### Decisões
* **Tabela bronze única `104_dfc_dfp` unindo MD+MI, não duas tabelas** -> Cada companhia reporta em apenas um método por exercício; a união é completa sem duplicação, com a origem por registro em `_source_file`
* **`METODO_DFC` derivada de `GRUPO_DFP` na Silver, integrada à chave de unicidade** -> Garante que registros de métodos distintos nunca colidam na deduplicação
* **Guardrail de arquivo vazio adaptado** -> Em anos parciais (ex.: 2026 em andamento), um dos arquivos pode estar vazio; a ingestão só PARA quando ambas as variantes estão vazias
* **Regras da camada gold derivadas de EDA, não de intuição** -> EDA 004 (15/11/2026) validou as premissas antes de planejar o gold: `6.05` é derivada (não aditiva), joins por `CD_CONTA`, fixar `ORDEM_EXERC`

### Implementado
* Notebook `104_cvm_dfp_dfc` (Bronze): união MD+MI, guardrails, reconciliação em 4 pontos, APPEND-ONLY com versionamento
* Notebook `204_cvm_dfp_dfc` (Silver): transformações padrão + `METODO_DFC` e `TIPO_CONTA`, REPLACE WHERE por ano
* `job_pipeline_semanal.yml` expandido para 9 tasks (4 trilhos bronze → silver)
* `EDA_004_analise_dfc_silver` e `test_integracao_dfc` criados e executados; invariante de método único confirmado (zero violações em 538 empresas × 6 anos)

### Key Insight
O invariante que sustentou a tabela bronze única foi confirmado nos dados, mas 12 empresas migram de método entre exercícios — o método é atributo do reporte, não da empresa. Por isso `METODO_DFC` precisa integrar a chave de unicidade, e `6.05` não pode ser somada como bloco aditivo (fórmula derivada `6.05 = 6.01 + 6.02 + 6.03 + 6.04` válida em 99,7% dos períodos).

---

## 07/10/2026 - Refatoração da Observabilidade: Fase 2 — Dashboard Rewrite

### Contexto
A Fase 1 transpôs `system.lakeflow` para `observabilidade_runs` e `observabilidade_tasks`. O dashboard ainda lia `observabilidade_jobs` (tabela aposentada no design) e fazia JOIN `observabilidade_execucoes + observabilidade_jobs` para combinar métricas de negócio com infraestrutura. A Fase 2 rewrita o dashboard para apontar para as novas tabelas, eliminando a dependência de `observabilidade_jobs`.

### Decisões
* **View `base_unificada` (JOIN `runs + execucoes`), não dataset compartilhado no dashboard** -> Dashboard Lakeview não tem dataset compartilhado reutilizável entre widgets. Uma view SQL no UC é a forma nativa de centralizar a lógica de JOIN. A view faz `LEFT JOIN observabilidade_runs ON execucoes.run_id = runs.run_id`, expondo colunas de infra (`period_end_time`, `task_result_state`) ao lado de métricas de negócio (`registros_processados`, `duracao_segundos`)
* **Três categorias de migração (A/B/C), não abordagem uniforme** -> Categoria A (9 datasets que liam `observabilidade_jobs` → `observabilidade_runs`), Categoria B (6 datasets que faziam JOIN `execucoes + jobs` → `base_unificada`), Categoria C (5 datasets com ajustes pontuais de FK/coluna). Cada categoria tem um padrão de mudança distinto
* **Mapeamento de colunas antigo → novo padronizado** -> `status='SUCCESS'` → `result_state='SUCCEEDED'`; `fim_ts` → `period_end_time`; `duracao_segundos` → `DATEDIFF(SECOND, period_start_time, period_end_time)`; `trigger_type='scheduled'/'periodic'` → `'cron'`; `trigger_type='one_time'` → `'onetime'`; `COALESCE(fim_ts, created_at)` → `COALESCE(period_end_time, ingested_at)`. Novos estados `CANCELLED` e `ERROR` adicionados
* **Template `.tpl` sincronizado como passo obrigatório** -> O template `painel_observabilidade.lvdash.json.tpl` usa `{{SCHEMA_PREFIX}}` para multi-ambiente. Toda mudança no dashboard live deve ser espelhada no template, senão o deploy em prod/test quebra

### Implementado
* View `base_unificada` criada no schema de apoio (DDL adicionada como célula 17 do notebook `001_ddl_create_tables`). View faz LEFT JOIN `observabilidade_execucoes + observabilidade_runs` por `run_id`
* Dashboard live migrado: 9 datasets Categoria A (`observabilidade_jobs` → `observabilidade_runs`), 6 datasets Categoria B (JOIN eliminado, consomem `base_unificada`), 5 datasets Categoria C (ajustes de FK e colunas). Dataset `obs_jobs` removido (31 → 30 datasets)
* Template `.tpl` sincronizado: `obs_jobs` removido, 20 datasets atualizados, `{{SCHEMA_PREFIX}}` em todas as queries, zero referências a `observabilidade_jobs`
* Validação: 30/30 datasets carregam sem erro no dashboard live. `base_unificada` retorna 404 linhas com 5 `task_result_state` distintos

### Key Insight
Dashboard Lakeview não tem conceito de dataset compartilhado entre widgets — cada widget tem sua própria query. Para eliminar a duplicação de lógica de JOIN, a alternativa nativa é uma view SQL no Unity Catalog. A view `base_unificada` centraliza o JOIN em um único ponto, e os 6 datasets da Categoria B consomem a view em vez de reimplementar o JOIN. A sincronização do template `.tpl` é facilmente esquecida: o dashboard live é editado pela UI, mas o template é a fonte para deploy em prod/test.

---

## 06/10/2026 - Refatoração da Observabilidade: Fase 1 — Transposição system.lakeflow

### Contexto
A Fase 0 criou `jobs_metadata` (lookup `job_id → job_name + ambiente`). A Fase 1 implementa a transposição: espelhar `system.lakeflow.job_run_timeline` e `job_task_run_timeline` em tabelas UC próprias (`observabilidade_runs`, `observabilidade_tasks`) via MERGE incremental diário, enriquecendo com `job_name` via JOIN em `jobs_metadata`.

### Decisões
* **MERGE incremental com watermark implícito** em vez de query direta ao `system.lakeflow` -> Retenção controlada (não purgada em 365d), RBAC nativo UC, CAST de STRING para BIGINT feito uma vez no MERGE
* **Notebook 005 como notebook Databricks (.ipynb), não .py** -> O notebook é executado via DABs como workspace notebook path, não como arquivo .py. O formato .ipynb é necessário para execução via Jobs
* **Job `transposicao_system` agendado às 07:00 BRT** -> Garante que `verificacao_diaria` (06:00) já tenha dados disponíveis no system.lakeflow. Pipeline semanal (segundas 07:00) entra na transposição de terça (T+1 aceitável)
* **UNPAUSED em Dev, PAUSED em Test** -> Test não tem jobs em execução agendada; a transposição em test seria vazia até que o ambiente seja ativado

### Implementado
* DDLs de `observabilidade_runs` (12 colunas) e `observabilidade_tasks` (13 colunas) adicionadas ao notebook `001_ddl_create_tables`
* Notebook `005_transposicao_system` criado em `05_apoio/` com 5 células: documentação, config, MERGE runs, MERGE tasks, validação
* MERGE incremental com watermark `MAX(period_start_time)` e enriquecimento via JOIN em `jobs_metadata`
* Job DABs `transposicao_system` criado (`resources/jobs/job_transposicao_system.yml`), diário 07:00 BRT, 2 tasks: `ddl_create_tables` -> `transposicao_system`
* `databricks.yml` atualizado com override `pause_status: PAUSED` para transposicao_system no target test
* Validação em Dev: 49 runs, 226 tasks, 0 `job_name` NULL, idempotência comprovada (0 inserts na re-execução)

### Key Insight
O `system.lakeflow` tem delay de 15-30 min entre a execução do job e a disponibilidade dos dados. O agendamento às 07:00 BRT (1h após a verificação diária) garante que os dados do dia já estejam disponíveis. O MERGE com watermark implícito (`MAX(period_start_time)`) torna a transposição self-healing: um gap de 1 dia é recuperado na próxima execução sem intervenção manual.

---

## 03/10/2026 - Refatoração da Observabilidade: Transposição system.lakeflow → UC

### Contexto
A observabilidade do pipeline dependia de logging em notebook (`config_parametros` inserindo contexto do job em `observabilidade_execucoes` e `observabilidade_jobs` via `dbutils.widgets.get()`). `system.lakeflow` já contém runs e tasks do workspace com retenção duradoura, RBAC nativo e consulta por não-admin, mas não tem `job_name` e armazena IDs como STRING. A duplicação entre logging manual e system era redundante — 8 colunas de infra em `observabilidade_execucoes` eram recuperáveis via transposição.

### Decisões
* **Transposição via MERGE incremental diário, não query direta ao system.lakeflow** -> Query direta tem retenção purgada, exige admin, e IDs como STRING exigem CAST em toda consulta. MERGE para tabelas UC próprias resolve os três: retenção controlada, RBAC nativo, CAST uma vez no MERGE
* **`observabilidade_execucoes` evolui no lugar via `ALTER TABLE`** -> As 8 colunas de infra migram para `observabilidade_runs`/`observabilidade_tasks`; a tabela preserva apenas métricas de negócio. Snapshot congelado antes da evolução preserva 209 registros pré-29/09
* **`jobs_metadata` como lookup manual (job_id → job_name + ambiente)** -> `system.lakeflow` não tem `job_name`. Enriquecimento via JOIN em tabela compartilhada, populada a partir do Bundle YAML
* **Dashboard rewrite antes da evolução do schema** -> 5+ datasets leem colunas que migrarão. Evolução do schema só após dashboard parar de referenciá-las
* **Aposentar `observabilidade_jobs`** -> Campos recuperáveis via `system.lakeflow.job_run_timeline`, que captura todos os runs do workspace (Dev + Test + manuais)

### Implementado
* Documento técnico `00_documentacao/tecnica/refatoracao_observabilidade.md` criado — design completo, plano de execução em 5 fases, schemas das novas tabelas, query padrão do dashboard
* Plano: Fase 0 (`jobs_metadata`) → Fase 1 (transposição + notebook 005) → Fase 2 (dashboard rewrite) → Fase 3 (snapshot + evolução + DRY) → Fase 4 (cleanup)
* Documento revisado contra skills de technical-writing, artifact-documentation e docs-sync: removidas métricas sem teste, contagens que desincronizam, registro de processo, tom argumentativo e decisões de bastidor

### Key Insight
Logging manual em notebook e `system.lakeflow` são fontes redundantes para os mesmos dados de execução. O system já captura runs e tasks do workspace inteiro com metadados ricos (trigger_type, result_state, execution_duration) — mas em STRING e sem `job_name`. A transposição (MERGE diário com CAST + enriquecimento via `jobs_metadata`) dá durabilidade e riqueza do system com tipagem e acessibilidade do UC. O logging manual deixa de ser fonte de verdade de infra e passa a registrar apenas métricas de negócio que o system não conhece.

---

## 03/10/2026 - Landing Zone Compartilhada entre Ambientes

### Contexto
O projeto tem tres ambientes (dev, test, prod). As schemas de escrita (bronze, silver, gold, apoio) sao isoladas por prefixo (`proj_cvm_dev_*`, `proj_cvm_test_*`, `proj_cvm_prod_*`), mas a landing zone (dado bruto da CVM em UC Volume) e unica e compartilhada. A questao surgiu ao provisionar o ambiente test: o compartilhamento fere o principio de separacao de ambientes?

### Decisoes
* **Landing zone compartilhada (`compartilhado_entre_ambientes: true`)** -> O dado bruto da CVM e imutavel e caro de re-baixar. Separar copias identicas de um dado publico seria custo de storage e tempo de download sem beneficio de isolamento
* **Trade-off aceito: teste nao exercita o download** -> O teste de integracao valida transformacao (bronze → silver) mas nao o passo de ingestao da fonte. Risco contido: o volume e read-only para os pipelines e apenas um job (`verificacao_diaria` de dev, UNPAUSED) escreve nele; em test, o mesmo job esta PAUSED
* **Caminho de mudanca declarado no config** -> `ambientes.json` prevê `compartilhado_entre_ambientes: false` com derivacao do schema do volume do prefixo do ambiente, se o requisito mudar

### Implementado
* `ambientes.json`: campo `volume.compartilhado_entre_ambientes: true` com `_nota_compartilhamento` explicando justificativa e trade-off
* `ambientes.json`: `volume.schema` = `proj_cvm` (sem prefixo de ambiente), lido por `config_parametros` via `vol_config["schema"]`
* Apenas o job `verificacao_diaria` (dev, UNPAUSED) escreve no volume; nos targets test e prod, o schedule esta PAUSED por override no `databricks.yml`

### Key Insight
Isolamento de ambientes protege a escrita, nao necessariamente a leitura de fonte imutavel. O dado bruto da CVM e publico e identico entre ambientes — separar copias adiciona custo sem aumentar seguranca ou confiabilidade. O principio de separacao aplica-se onde o ambiente altera o dado (schemas bronze/silver/gold/apoio), nao onde o dado e imutavel por natureza. A configuracao declarativa (`compartilhado_entre_ambientes: false`) permite reverter a decisao sem refactor se o requisito mudar.

---

## 03/10/2026 - Correção: Import de transformacoes_silver em Jobs

### Contexto
Os notebooks silver (201_cvm_dfp_dre, 202_cvm_dfp_bpa, 203_cvm_dfp_bpp) falhavam em jobs com INVALID_RUN_CONFIGURATION. Usavam `%run ../05_apoio/transformacoes_silver`, mas `transformacoes_silver` existe como FILE (.py), não como NOTEBOOK. O comando `%run` do Databricks só resolve notebooks.

### Decisões
* **Import via `dbutils.notebook.entry_point.getDbutils().notebook().getContext()`, não `importlib` com `__file__`** -> `__file__` não está disponível em notebooks executados por jobs. O contexto Databricks nativo obtém o caminho do notebook e deriva o project root dinamicamente, funcionando tanto em execução interativa quanto em jobs

### Implementado
* Célula de import substituída nos 3 notebooks silver: obtém caminho via contexto Databricks, deriva project root removendo 2 segmentos (`/02_silver/notebook_name`), adiciona `05_apoio/` ao `sys.path`, importa as 3 funções diretamente
* Comportamento idêntico mantido: notebooks continuam executando as mesmas transformações (normalizar_escala_monetaria, derivar_hierarquia_conta, deduplicar_por_versao)

### Key Insight
O método de import em notebooks Databricks depende do contexto de execução: `__file__` funciona em notebooks interativos mas não em jobs; `dbutils.notebook.entry_point.getDbutils().notebook().getContext()` é a única forma robusta de obter caminho em ambos os contextos.

---

## 01/10/2026 - Segurança do Repositório (Dependabot + CodeQL)

### Contexto
O portfólio no GitHub não tinha automação de segurança. Três repositórios (projeto-cvm-dados-financeiros, databricks-genie-skills, genie-skills-eval) precisavam de detecção de vulnerabilidades em dependências e code scanning estático.

### Decisões
* **Dependabot com github-actions e pip** -> Monitora actions versionadas nos workflows e dependências Python quando manifestos existirem. Semanal às segundas
* **CodeQL com github/codeql-action@v3** -> Action oficial do GitHub para análise estática. Linguagem detectada por repositório: Python (CVM e eval), auto-deteccao (skills, repo de markdown)
* **Um commit por repositório** -> Escopos técnicos distintos, revert independente

### Implementado
* `.github/dependabot.yml` + `.github/workflows/codeql.yml` criados e commitados nos 3 repositórios
* CVM: Dependabot monitora github-actions + pip; CodeQL analisa Python
* Skills: Dependabot monitora github-actions; CodeQL sem campo `languages` (auto-deteccao)
* Eval: Dependabot monitora github-actions; CodeQL analisa Python (19 arquivos .py)
* README.md do CVM atualizado: badge CodeQL, árvore de diretórios, seção Segurança

### Key Insight
CodeQL não suporta o valor `languages: auto` na action init — quando o repositório não tem código em linguagem suportada, a omissão do campo `languages` é a forma correta de habilitar auto-deteccao.

---

## 30/09/2026 - Versionamento do Dashboard de Observabilidade no Git (DAB + Multi-ambiente)

### Contexto
O Painel Observabilidade CVM existia como um asset isolado no workspace, fora do Git folder do projeto. O projeto ja usa Declarative Automation Bundles (databricks.yml) com padrao `include: resources/**/*.yml`, mas apenas jobs eram versionados. Para versionar o dashboard, era necessario exporta-lo como `.lvdash.json` e declara-lo como recurso do bundle. Adicionalmente, as 47 referencias ao schema `workspace.proj_cvm_dev_05_apoio` nas queries do dashboard estavam hardcoded para dev, impedindo deploy em prod/test sem alteracao manual.

### Decisoes
* **Exportar via Python SDK (`w.lakeview.get().serialized_dashboard`), nao CLI** -> O `databricks` CLI so funciona no web terminal; em `executeCode` (shell) retorna erro. O Python SDK e a unica via programatica para exportar Lakeview dashboards
* **Template `.tpl` + script de pre-processamento para multi-ambiente** -> DABs nao fazem substituicao de variaveis dentro de `.lvdash.json` — o JSON e tratado como blob opaco. A unica forma de parametrizar queries por ambiente e pre-processing: template com `{{SCHEMA_PREFIX}}` + script que substitui por `proj_cvm_dev`/`proj_cvm_prod`/`proj_cvm_test`
* **Manter `.lvdash.json` (versao dev) versionado no Git, nao gitignored** -> Mais simples e funciona out-of-the-box para dev. Para prod/test, o script `gen_dashboard.py` regenera o arquivo antes do deploy. Gitignoring exigiria passo extra antes de todo deploy, ate para dev

### Implementado
* `resources/dashboards/painel_observabilidade.lvdash.json`: exportado via `w.lakeview.get()` — 94.720 bytes, 5 paginas, 31 datasets
* `resources/dashboards/painel_observabilidade.lvdash.json.tpl`: template com `{{SCHEMA_PREFIX}}` substituindo 47 ocorrencias de `proj_cvm_dev`
* `resources/dashboards/dashboard_observabilidade.yml`: declara recurso `painel_observabilidade` no DAB com `warehouse_id` e tags
* `scripts/gen_dashboard.py`: script que le o `.tpl`, substitui `{{SCHEMA_PREFIX}}` pelo prefixo do target, valida JSON e escreve o `.lvdash.json`
* Commit e push na branch `main`: 4 arquivos, mensagem `feat(apoio): Adiciona versionamento do dashboard de observabilidade no DAB`

### Key Insight
DABs nao fazem substituicao de variaveis dentro de arquivos `.lvdash.json` — o JSON e tratado como blob opaco pelo bundler. A unica forma de parametrizar SQL queries de um dashboard Lakeview para multiplos ambientes e pre-processing externo: um template com placeholders + um script que gera o arquivo final por target. O `databricks` CLI so funciona no web terminal; em `executeCode` (shell) ele rejeita a execucao. Para exportar dashboards Lakeview programaticamente, usar `w.lakeview.get(dashboard_id).serialized_dashboard` do Python SDK.

---

## 28/09/2026 - Passo 2: Observabilidade End-to-End (Contexto do Job, MERGE e Painel)

### Contexto
O Passo 2 do arquitetura.md exigia captura de contexto do job (job_id, run_id, task_key) nas tabelas de observabilidade. `os.getenv('DATABRICKS_JOB_ID')` retorna NULL em Serverless Compute — a unica forma de capturar contexto do job e via dynamic value references (`{{job.id}}`) em `base_parameters` do job, lidos no codigo via `dbutils.widgets.get()`. Separadamente, o MERGE em `observabilidade_jobs` falhava silenciosamente com `DATATYPE_MISMATCH` (TIMESTAMP vs STRING) engolido pelo try/except.

### Decisoes
* **Substituir `os.getenv()` por `dbutils.widgets.get()` com helper `_capturar_contexto_job()`** -> `os.getenv()` nao funciona em Serverless Compute; dynamic value references via `base_parameters` e a unica via. Helper centraliza a captura com fallback seguro
* **`CAST(... AS TIMESTAMP)` no MERGE de `observabilidade_jobs`** -> O MERGE passava `inicio_ts`/`fim_ts` como STRING (via `_sql_str`), mas a tabela tem TIMESTAMP. `GREATEST(t.fim_ts, s.fim_ts)` rejeita tipos mistos. CAST no SELECT do source resolve
* **Capturar `_inicio_notebook = datetime.now()` antes do loop, nao dentro** -> A variavel `inicio = time.time()` existia mas era per-ano (float, dentro do loop). Sem captura no escopo do notebook, `inicio_ts` e `duracao_segundos` ficavam sempre NULL em `observabilidade_jobs`
* **Painel com 4 paginas, datasets SQL (nao metric views)** -> Dashboard de observabilidade e leitura simples de 4 tabelas — SQL direto e suficiente; metric views seria over-engineering

### Implementado
* `config_parametros.py`: helper `_capturar_contexto_job()` via `dbutils.widgets.get()`; `registrar_observabilidade_execucao()` e `registrar_observabilidade_job()` capturam contexto internamente; CAST no MERGE de `observabilidade_jobs`
* 6 notebooks (101,102,103,201,202,203): removidos `os.getenv()` + guards; adicionado `_inicio_notebook = datetime.now()` antes do loop; `registrar_observabilidade_job(inicio_ts=_inicio_notebook, ...)` passando ambos os timestamps
* 2 jobs (890867014997453 pipeline, 348419458655416 verificacao diaria): `base_parameters` com `JOB_ID={{job.id}}`, `JOB_NAME={{job.name}}`, `RUN_ID={{job.run_id}}`, `TASK_KEY={{task.name}}`, `TRIGGER_TYPE={{job.trigger.type}}` em todas as tasks
* Painel "Painel Observabilidade CVM": 4 paginas (Orquestracao, Execucao, Qualidade, Ingestao), 10 widgets (3 counters + 3 bar charts + 4 tables), 5 datasets SQL, paginas duplicadas removidas, SQL corrigido (obs_jobs ORDER BY quebrado, obs_ingestao coluna `bytes_arquivo` inexistente)
* Validacao: run 567806516956 SUCCESS — `observabilidade_jobs` com `inicio_ts`, `fim_ts`, `duracao_segundos=480s`, `status=SUCCESS`; `observabilidade_execucoes` com 36 registros (6 tasks x 6 anos), todos com `job_id`/`run_id`/`task_key`/`job_name`/`trigger_type` preenchidos

### Key Insight
`os.getenv('DATABRICKS_JOB_ID')` nao funciona em Serverless Compute — e um padrao copiado de clusters tradicionais que falha silenciosamente no runtime alvo. A unica forma de capturar contexto do job em Serverless e via dynamic value references (`{{job.id}}`) em `base_parameters` do job, lidos no codigo via `dbutils.widgets.get()`. O try/except nas funcoes de observabilidade engolia tanto o `os.getenv` falhando quanto o `DATATYPE_MISMATCH` do MERGE — dois silencios independentes na mesma cadeia de chamada. Silencio composto: quando try/except envolve uma funcao que chama outra funcao que tambem tem try/except, o erro externo nao diz nada sobre onde a cadeia quebrou.

---

## 27/09/2026 - Reforma do DDL e Correcao de Silencio em Observabilidade

### Contexto
O DDL (001_ddl_create_tables) acumulou migrations em cascata (ALTER TABLE condicionais, try/except) que mascaravam falhas de schema e impediam rastreio. O usuario reescreveu o DDL para ser estritamente declarativo (apenas CREATE IF NOT EXISTS). A execucao do pipeline (run 676949842358639) confirmou 7/7 tasks SUCCESS, mas a task DDL demorou 672s. Validacao da observabilidade revelou zero novos registros gravados nesta run.

### Decisoes
* **DDL estritamente declarativo (CREATE IF NOT EXISTS), sem ALTER/migrations** -> Migrations condicionais e try/except mascaravam falhas de schema. Tabelas preexistentes com schema defasado devem ser dropadas e recriadas manualmente fora do DDL
* **Diagnostico do tempo de DDL: cold start do serverless, nao codigo** -> O DDL e a primeira task de todos os jobs (sem depends_on). Paga spin-up do Spark + handshake Unity Catalog. Tasks seguintes reaproveitam compute aquecido. Operacoes DDL medidas diretamente: 2.9s total. O %run config_parametros (38KB) nao e o gargalo — todos os notebooks fazem %run e nao tem o overhead
* **Remover id_run das funcoes de observabilidade no config_parametros** -> As tabelas observabilidade_execucoes e observabilidade_jobs nao tem coluna id_run (removida em reformulacao anterior). As funcoes ainda referenciavam id_run no INSERT/MERGE. O try/except engolia a falha silenciosamente — exatamente o problema que a reforma tentava resolver

### Implementado
* `001_ddl_create_tables`: reescrito pelo usuario — apenas CREATE IF NOT EXISTS para schemas bronze/silver/gold/apoio e todas as tabelas. Sem ALTER, sem migrations, sem try/except. Arquivos inuteis removidos
* `config_parametros`: 7 patches — removido `id_run` de `registrar_observabilidade_execucao` (assinatura, INSERT, VALUES) e de `registrar_observabilidade_job` (import uuid, geracao uuid5, MERGE ON trocado para `t.job_id = s.job_id AND t.run_id = s.run_id`, SELECT/INSERT/VALUES)
* Pipeline run 676949842358639: 7/7 tasks SUCCESS (DDL 672s, Bronze 280-319s, Silver 138-162s)
* Observabilidade pos-run: zero novos registros nas tabelas — INSERT/MERGE falhavam silenciosamente pela divergencia de schema

### Pendencias
* observabilidade_jobs foi removida do DDL (rollback estrutural); colunas landing voltaram em observabilidade_execucoes. Refatoracao do modelo de observabilidade e do config_parametros permanece pendente
* Deploy e re-execucao necessarios para validar a correcao do id_run

### Key Insight
A reforma do DDL eliminou o Frankenstein das migrations mas expos um segundo silencio: as funcoes de observabilidade no config_parametros ainda referenciavam `id_run` (coluna removida do schema), e o try/except engolia o erro. Dois silencios independentes — um no DDL, um no config — mascaravam a mesma classe de falha. Remover try/except do DDL nao basta se as funcoes chamadas por outros notebooks continuam engolindo erros. A refatoracao do modelo de observabilidade ficou pela metade: o schema foi reformulado mas as funcoes nao foram atualizadas junto.

---

## 27/09/2026 - Validacao do Redesign CARGA e Remocao de notebook_path

### Contexto
O redesign dos 6 notebooks Bronze/Silver para suportar CARGA="completa" (DELETE WHERE _last_modified_cvm + append limpo na Bronze; idempotencia via last_modified_cvm na Silver) foi aplicado mas o primeiro run de validacao aparentou nao ter gravado dados. Investigacao revelou erro de conversao de timestamp UTC para UTC-3: o run 880784226550252 ocorreu das 20:51 as 21:00 (UTC-3), nao 22:11, e os 72 guardrails gravados durante esse periodo confirmam que o redesign funcionou. Separadamente, a coluna `notebook_path` em `observabilidade_guardrails` era sempre NULL porque `dbutils.notebook.getContext().notebookPath()` falha silenciosamente em Spark Connect (Serverless), e o try/except engole a excecao. A coluna era redundante -- `etapa` + `fonte` ja identificam o notebook.

### Decisoes
* **Remover notebook_path de observabilidade_guardrails, nao corrigir a captura** -> A informacao e redundante: `etapa` + `fonte` identificam o notebook de origem. Corrigir a captura em Spark Connect adicionaria complexidade para preencher uma coluna sem valor analitico
* **ALTER TABLE DROP COLUMN em vez de recriar a tabela** -> Delta Lake suporta DROP COLUMN com column mapping habilitado, preservando os 216 registros existentes sem reprocessamento
* **Habilitar column mapping (delta.columnMapping.mode = name)** -> Pre-requisito do Delta para DROP COLUMN; alteracao irreversivel mas sem impacto operacional

### Implementado
* **Validacao do redesign CARGA="completa"**: 72 novos guardrails (36 bronze + 36 silver), todos PASS; Bronze com 2 versoes CVM (V1+V2) sem V3; Silver sem duplicacao; controle_ingestao de Silver agora grava last_modified_cvm (antes era NULL)
* `config_parametros.py`: removido bloco try/except de captura de `notebook_path` e coluna do INSERT na funcao `registrar_guardrail()`
* `001_ddl_create_tables.py`: removida coluna `notebook_path` da DDL de `observabilidade_guardrails`
* `ALTER TABLE observabilidade_guardrails SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')` + `DROP COLUMN notebook_path` (216 registros preservados, 13 colunas restantes)
* `arquitetura.md`: removida linha `notebook_path` da DDL documentada de `observabilidade_guardrails`

### Key Insight
`dbutils.notebook.getContext().notebookPath()` falha silenciosamente em Spark Connect (Serverless compute) -- o try/except com `pass` esconde a falha e a coluna fica sempre NULL. Quando uma coluna e redundante e a captura depende de API que nao funciona no runtime alvo, remover a coluna e mais limpo que tentar corrigir a captura. Separadamente, converter epoch millis para timezone local e erro facil de cometer e dificil de detectar -- sempre validar com `datetime.fromtimestamp()` antes de filtrar por timestamp.

---

## 26/09/2026 - Testes de Integracao BPA e BPP + Cadeia Sequencial no Job

### Contexto
O job de testes de integracao cobria apenas DRE. As demonstracoes BPA e BPP nao tinham testes E2E, deixando duas das tres demonstracoes sem validacao automatizada de Bronze→Silver. O notebook `test_integracao_dre.py` ja estabelecia o padrao (5 validacoes em try/except, coleta em lista `resultados`, resumo final com raise).

### Decisoes
* **Replicar o padrao do DRE, nao criar novo** -> O notebook de testes DRE ja tinha o padrao correto. Replicar para BPA e BPP e mais seguro que redesenhar
* **Cadeia sequencial DRE→BPA→BPP em vez de paralelo** -> O job de testes executa sequencial com fail-fast: se DRE falhar, BPA e BPP nao executam. Cada demonstracao tem 3 tasks (Bronze, Silver, validacao) e a proxima depende da validacao da anterior
* **Task key renomeado: `validacoes_integracao` → `validacoes_integracao_dre`** -> O nome generico era heranca de quando so existia DRE. Com 3 validacoes, o sufixo remove ambiguidade

### Implementado
* `06_testes/test_integracao_bpa.py`: 9 celulas replicando o padrao DRE, tabelas 102_bpa_dfp/202_bpa_dfp, 5 validacoes, resumo final
* `06_testes/test_integracao_bpp.py`: 9 celulas replicando o padrao DRE, tabelas 103_bpp_dfp/203_bpp_dfp, 5 validacoes, resumo final
* `resources/jobs/job_testes_integracao.yml`: 6 tasks adicionadas (tasks 5-10), task 4 renomeada, dependencia do cleanup atualizada
* Deploy do bundle no target test e execucao: 10/10 tasks SUCCESS em ~4 min
* Commit `e8ef05a` no main

### Key Insight
BPA e BPP nao tem `DT_INI_EXERC` — a coluna existe na DRE mas nao nessas duas demonstracoes. A ausencia nao afeta nenhuma validacao porque `DT_INI_EXERC` nao e parte da chave de particionamento da Window Function nem das PKs validadas. A replicacao do padrao DRE para BPA e BPP foi literal, confirmando que o padrao de testes e agnostico a colunas especificas de cada demonstracao.

---

## 23/09/2026 - Correcao de %run, SCHEMA_SUFFIX e Refatoracao do Notebook de Testes

### Contexto
O job de testes de integracao falhava em `validacoes_integracao` com `NameError: SCHEMA_BRONZE is not defined`. Investigacao revelou tres bugs encadeados: o `%run` nao executava (metadado de magic ausente), `SCHEMA_SUFFIX` ainda era referenciado apos migracao para `AMBIENTE`, e a validacao 3 assumia `count_bronze == count_silver` sem descontar duplicatas.

### Decisoes
* **Corrigir %run manualmente pela UI** -> O `editAsset` escreve `# MAGIC %run` como texto sem marcar o metadado interno de magic; o runtime trata como comentario Python e ignora. A UI marca o metadado ao digitar `%run` na celula. Correcao manual e o workaround
* **Trocar SCHEMA_SUFFIX por AMBIENTE no notebook de testes** -> A migracao para `ambientes.json` descontinuou `SCHEMA_SUFFIX` mas 3 linhas no `test_integracao_dre.py` ainda o referenciavam
* **Validacao 3: `count_silver == count_bronze - duplicatas_bronze`** -> A Silver aplica `ROW_NUMBER=1` sobre `(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC)` que colapsa duplicatas exatas da Bronze. Nao usar `Silver <= Bronze` pois passaria mesmo perdendo metade dos dados
* **Coletar resultados em vez de abortar na primeira falha** -> Cada validacao roda em try/except, registra dict em `resultados` (nome, status, esperado, obtido, mensagem). Celula final imprime tabela e levanta AssertionError unica listando TODAS as falhas
* **Validacao 4: incluir `ORDEM_EXERC` na chave** -> A DRE traz exercicio corrente (ULTIMO) e anterior (PENULTIMO) para a mesma conta; a PK e 4 colunas, nao 3

### Implementado
* `config_parametros.py`: cabecalho `%md` duplicado removido (causa raiz do `%run` misturado com markdown)
* 3 notebooks (000, 003, test_integracao_dre): `%run` isolado em celula propria (corrigido manualmente pela UI)
* `test_integracao_dre.py`: 3 referencias a `SCHEMA_SUFFIX` trocadas por `AMBIENTE` (linhas 9, 29, 168)
* `test_integracao_dre.py`: refatoracao completa -- 5 validacoes em try/except, lista `resultados`, tabela final, assert unico
* `test_integracao_dre.py`: validacao 4 com 4 colunas, validacao 5 confirmada (3 colunas de metadados existem na Bronze)
* Commits: `9d3fe44` (isolamento %run), `c4b2034` (limpeza), `dc11d22` (SCHEMA_SUFFIX->AMBIENTE), `4fbe66e` (validacao 3), `bf1583d` (refatoracao coletar-resultados)

### Key Insight
O `editAsset` escreve `# MAGIC %run` como texto sem marcar o metadado da celula -- o arquivo passa no git e falha na execucao. Celula de magic se corrige pela UI, nao por API. Separadamente, a fonte CVM traz linhas duplicadas (76 em 2021, todas de INTER & CO, CNPJ 42.737.954/0001-21). A Window Function do 201 as elimina como efeito colateral de um filtro desenhado para versionamento, nao para deduplicacao de origem. Comportamento conhecido: Bronze pode ter duplicatas; Silver as colapsa; testes devem descontar.

---

## 23/09/2026 - Alinhamento de Observabilidade (Grupo A)

### Contexto
Diagnostico de observabilidade do projeto revelou que 4 dos 6 notebooks (101, 102, 201, 202) nao seguiam o padrao de resiliencia ja estabelecido em 103 e 203. Usavam `print()` em vez de `logging` estruturado, nao registravam `FAILED` na tabela de controle, nao mediam duracao por ano, nao tinham `try/except` com isolamento de falhas, e nao geravam relatorio final de execucao.

### Decisoes
* **Alinhar 4 notebooks ao padrao 103/203, nao o contrario** -> 103 e 203 ja tinham o padrao correto (logger, try/except por ano, FAILED no controle, duracao, relatorio). Replicar o que funciona e mais seguro que redesenhar
* **Grupo A primeiro (alinhamento), Grupo B depois (novas metricas)** -> Alinhar o que existe e baixo risco e alto valor. Novas colunas/metricas exigem ALTER TABLE e reprocessamento -- medio risco, pode esperar
* **try/except envolve TODO o processamento do ano, nao so a extracao** -> Em 101/102 o try cobria apenas a extracao; transformacao e gravacao ficavam de fora. Um erro na gravacao derrubava o notebook inteiro

### Implementado
* **101 DRE Bronze**: imports (logging, time) + `logging.basicConfig` + logger substitui print + try/except envolve extracao->transformacao->gravacao->controle + `FAILED` no `controle_ingestao` + duracao por ano + logs `[SUCESSO]`/`[FALHA]`
* **102 BPA Bronze**: mesmas mudancas adaptadas para BPA
* **201 DRE Silver**: logger + try/except por ano (nao tinha) + `FAILED` no controle (nao tinha) + `time.time()` + `count_registros = df_silver.count()` + nova celula RELATORIO FINAL com `anos_sucesso`/`anos_falha` + `raise RuntimeError` se houve falha
* **202 BPA Silver**: mesmas mudancas adaptadas para BPA (sem `DT_INI_EXERC` e `TIPO_ESTRUTURAL`, que BPA nao tem)
* **Descoberta**: tabela `observabilidade_execucoes` (26 colunas) ja existe no DDL 001 mas NENHUM notebook a popula -- todos gravam em `controle_ingestao` (8 colunas). Grupo B precisa decidir se migra ou adiciona colunas

### Key Insight
O projeto ja tinha o padrao correto de observabilidade (em 103/203) mas nao o aplicava uniformemente. Quando um padrao funciona em parte do codigo, a divida tecnica nao esta em cria-lo -- esta em replica-lo. A `observabilidade_execucoes` orfa mostra que criar infraestrutura sem conectar quem a usa e trabalho pela metade.

---

## 22/09/2026 - Jobs Reais no Bundle, Target test e Criterio Assimetrico

### Contexto
O pytest quebrava no runner do GitHub porque config_parametros executava _carregar_config_ambiente em escopo de modulo e sem Databricks levantava FileNotFoundError. Separadamente, os jobs CVM reais rodavam soltos na UI, o YAML do bundle era ficcao (8 tasks) e o target ci nao existia no ambientes.json.

### Decisoes
* **Criterio assimetrico de degradacao no config** -> _encontrar_ambientes_json devolve None; sem dbutils degrada para dev/incremental (erro barato), com dbutils levanta FileNotFoundError (erro caro)
* **Partir dos jobs reais, nao consertar o YAML antigo** -> job_verificacao_diaria.yml e job_pipeline_semanal.yml espelhando tasks/schedules dos jobs reais. job_pipeline_cvm.yml apagado
* **Presets no dev para preservar nomes e schedules** -> mode: development prefixa e pausa; presets: { name_prefix: "", trigger_pause_status: UNPAUSED } reverte ambos
* **Target ci -> test** -> ambientes.json so conhece dev/test/prod. ANOS_OVERRIDE tem precedencia sobre CARGA=completa (linha 636): job de teste usa ANOS_OVERRIDE=2021 sem CARGA

### Implementado
* config_parametros: Estrategia 0 (__file__), -> str | None, criterio assimetrico, teste novo, ruff per-file-ignores
* job_verificacao_diaria.yml + job_pipeline_semanal.yml: AMBIENTE: ${bundle.target}. job_pipeline_cvm.yml + TEMPLATE_github_workflow.yml apagados
* databricks.yml: presets no dev; target ci -> test (proj_cvm_test)
* ambientes.json: test.existe=true; _nota_test atualizada
* job_testes_integracao.yml: SCHEMA_SUFFIX -> AMBIENTE; ANOS_OVERRIDE 2010 -> 2021; sem CARGA
* .github/workflows/testes_integracao.yml: ci/dev -> test/dev
* Bundle: 6 jobs-lixo apagados (UI), diretorios stale .bundle/ limpos

### Key Insight
Criterio assimetrico de degradacao: tolerante onde o erro e barato, intolerante onde o erro e caro. Fora do Databricks (pytest, clone), degradar para dev/incremental e inofensivo -- ninguem grava. Dentro do Databricks, degradar significaria um job com --target test escrevendo silenciosamente em proj_cvm_dev. A mesma funcao aplica duas politicas opostas porque o custo do erro e diferente em cada contexto.

---

## 21/09/2026 - Parametrizacao de Ambiente e Migracao de Schemas

### Contexto
O projeto tinha ~75 referencias hardcoded a `proj_cvm_*` em 11 arquivos .py. Qualquer mudanca de ambiente (dev->test->prod) exigia find-and-replace manual em todos os notebooks. O eixo AMBIENTE ja existia no `ambientes.json` mas os notebooks ignoravam o config e montavam nomes de schema por conta propria. O widget `MODO_DEV` nos 6 notebooks Bronze/Silver duplicava a logica de `CARGA` ja adicionada ao config. A tabela `controle_ingestao` era criada num notebook separado (002), o que quebrava a primeira execucao em schema novo.

### Decisoes
* **Substituir 75 referencias hardcoded por variaveis do config** -> Todo nome de schema, tabela e volume e derivado de `ambientes.json` via `config_parametros`. Nenhum notebook monta nome por conta propria. Principio: fonte unica, zero excoes
* **`MODO_DEV` removido, substituido por `CARGA` do config** -> O eixo CARGA (incremental/completa) ja controla a janela de anos via `inicializar_anos_processar()`. O widget era redundante e tinha default diferente entre Bronze (False) e Silver (True), causando comportamento inconsistente
* **`controle_ingestao` movida para o fluxo de DDL (`001_ddl_create_tables`)** -> Schema novo sem essa tabela quebra na primeira execucao do orquestrador (`get_novos_anos_para_processar` faz SELECT nela). O 002 permanece como validacao idempotente, mas a criacao primaria esta no 001
* **`ANO_INICIAL_CVM = 2010` -> `ANO_INICIAL_PROJETO = 2021`** -> A janela do projeto comeca em 2021, alinhada com a landing zone. `CARGA=completa` agora processa 2021-ano corrente. Antes processava 2010-ano corrente, mas nenhuma tabela tinha dados anteriores a 2021
* **`SCHEMA_VOLUME` derivado de `ambientes.json`** -> O schema do volume (`proj_cvm`) e compartilhado entre ambientes. Agora lido do JSON via `vol_config["schema"]`, nao hardcoded no 003_download
* **Migracao via CTAS (CREATE TABLE LIKE + INSERT INTO SELECT)** -> Mais rapido que reprocessamento. Silver comparada ano a ano (18/18 pares batem) antes do drop dos schemas antigos

### Implementado
* `config_parametros`: `ANO_INICIAL_CVM` -> `ANO_INICIAL_PROJETO = 2021`; `SCHEMA_VOLUME` adicionado (derivado de `ambientes.json`); linha longa do print quebrada para ruff
* `003_download`: fallback de anos alterado de `range(ano_atual - 5, ...)` para `range(ANO_INICIAL_PROJETO, ...)`; `proj_cvm` -> `{SCHEMA_VOLUME}` no CREATE SCHEMA/VOLUME
* `001_ddl_create_tables`: `%run config_parametros` adicionado; todas as DDL convertidas para f-strings com `{SCHEMA_BRONZE}`, `{SCHEMA_SILVER}`, `{SCHEMA_GOLD}`, `{SCHEMA_APOIO}`; `controle_ingestao` CREATE TABLE adicionada
* `002_ddl_controle_ingestao`: `%run config_parametros` adicionado; DDL convertidas para f-strings
* `099_ddl_table_comments`: `%run config_parametros` adicionado; COMMENT ON TABLE/COLUMN convertidos para f-strings
* `000_orquestrador_pipeline`: comentario sem schema cravado
* `004_verificacao_diaria_landing`: `workspace.proj_cvm_05_apoio` -> `{CATALOG_NAME}.{SCHEMA_APOIO}`; comentario da landing zone limpo
* `101-103 Bronze`: `MODO_DEV` removido; `SCHEMA_BRONZE`/`SCHEMA_APOIO` em f-strings; `.saveAsTable` convertido para f-string
* `201-203 Silver`: `MODO_DEV` removido; `SCHEMA_SILVER`/`SCHEMA_BRONZE`/`SCHEMA_APOIO` em f-strings; `spark.table` e `.saveAsTable` convertidos para f-strings
* `tests/test_config_parametros.py`: 3 assertes de 2010 atualizados para 2021
* Migracao: 4 schemas `proj_cvm_dev_*` criados; 8 tabelas copiadas via CTAS; Silver comparada ano a ano (18/18); 4 schemas antigos dropados com CASCADE
* Verificacao: `grep -rn "proj_cvm" --include=*.py .` (excluindo 04_exploracao, config, tests) vazio; `grep -rn "MODO_DEV" --include=*.py .` vazio; `ruff check .` verde; `pytest tests/` 8/8 verde

### Key Insight
Parametrizacao nao e so substituir strings -- e garantir que a fonte unica cobre todas as excoes. O `SCHEMA_VOLUME` era a excecao escondida: o volume mora num schema proprio (`proj_cvm`) que nao segue a regra de composicao de nomes. Sem declara-lo no `ambientes.json`, a "fonte unica" tinha um furo -- o 003_download era o unico arquivo que sabia o nome do schema do volume. Declarar `volume.schema` no JSON fechou a brecha: agora o config deriva 100% dos nomes, sem excoes.

---

## 20/09/2026 - Enriquecimento Hierarquico de Contas na Silver

### Contexto
Os dados CVM trazem contas contabeis em estrutura hierarquica por notacao de pontos (`CD_CONTA`), ate 5 niveis. Somar todos os registros de uma empresa soma pais + filhos, inflando o total (double-counting). A Silver nao tinha colunas para filtrar por nivel, e `ST_CONTA_FIXA` (que distingue contas fixas da estrutura CVM de detalhamentos por empresa) existia na Bronze mas foi descartada na projecao Silver.

### Decisoes
* **Enriquecimento hierarquico e Silver, nao Gold** → Derivar `NIVEL_CONTA`, `CD_CONTA_PAI`, `CD_CONTA_RAIZ` de `CD_CONTA` e transformacao tecnica agnostica de negocio (qualquer engenheiro sem contexto de dominio faria). Modelagem dimensional para consumo e Gold
* **Projetar `ST_CONTA_FIXA` da Bronze** → A coluna existia na fonte mas foi descartada na projecao Silver original. Agora preservada para distinguir contas fixas (S) de detalhamentos por empresa (N)
* **Descricao mais frequente para `dim_conta` futura** → A CVM nao publica lista oficial de contas com descricao canonica. Validacao empirica: 100% das contas fixas presentes em 2021 e 2025 tem a mesma descricao mais frequente. Abordagem aceita como estavel na pratica

### Implementado
* `ALTER TABLE` nas 3 tabelas Silver (201, 202, 203) adicionando `ST_CONTA_FIXA STRING`, `NIVEL_CONTA INT`, `CD_CONTA_PAI STRING`, `CD_CONTA_RAIZ STRING`
* Notebooks 201, 202, 203: imports (`split`, `size`, `regexp_extract`, `lit`), derivacao das 4 colunas na etapa de transformacao, adicao na projeção explicita
* DDL 001: `CREATE TABLE` atualizado para as 3 tabelas Silver (ambientes novos ja nascem com as colunas)
* Reprocessamento completo: DRE (162.885 registros), BPA (308.988), BPP (528.436) — 2021 a 2026
* Validacao: 962 contas unicas (236 DRE + 323 BPA + 403 BPP), zero sobreposicao entre demonstracoes, rollup confirmado (Petrobras BPA 2025: Ativo Total = 1.223 bi = 140 bi Circulante + 1.083 bi Nao Circulante)

### Key Insight
`ST_CONTA_FIXA` estava na Bronze mas foi descartada na projecao Silver — a projecao explicita que protege contra mudancas de schema na Bronze tambem descarta colunas uteis. Cada coluna descartada precisa ser justificada; colunas da fonte que carregam metadados estruturais (como `ST_CONTA_FIXA`) devem ser preservadas na Silver, mesmo que nao sejam usadas imediatamente, porque o custo de preservar e zero e o custo de redescobrir a omissao e um reprocessamento completo.

---

## 20/09/2026 - Invariante do Bronze e Cegueira a Republicacoes

### Contexto
Investigacao sobre por que a estrategia de gravacao do Bronze alternou entre APPEND-ONLY e DELETE+APPEND ao longo de dois meses revelou que a decisao nunca esteve ancorada em um criterio, apenas em uma estrategia. Em 03/08 a validacao de `last_modified_cvm` foi removida e, na sequencia, APPEND-ONLY foi condenado por nao ser idempotente: a premissa que o sustentava foi retirada e depois cobrada. O 103, criado em 10/08, nasceu com a verificacao de idempotencia, divergindo de 101/102 ate a convergencia posterior, que nao ficou registrada.

Diagnostico de 19/09 encontrou a mesma mecanica se repetindo. A funcao `get_anos_com_atualizacao_cvm` falhava com `TypeError: can't compare offset-naive and offset-aware datetimes`, e a chamada foi desconectada em vez de corrigida. A funcao ficou orfa. Resultado: a deteccao conhece apenas dois estados, nunca processado e fantasma (SUCCESS sem dados). Nao existe o estado "processado mas a fonte mudou".

### Invariante (criterio, nao estrategia)
O Bronze preserva toda versao publicada pela fonte. Idempotencia vem da verificacao previa de `Last-Modified`, nunca de apagar linha.

Decorrencias, que nao sao decisoes independentes:
* Bronze: APPEND puro + `_versao_ingestao` incremental + verificacao previa
* Silver: le Bronze filtrando a versao mais recente por Window Function
* Silver: `REPLACE WHERE` por periodo (substituicao atomica)
* HTTP a CVM existe apenas em notebooks que buscam dados (003, 004). Notebooks de execucao (101/102/103, 201/202/203) nunca falam com a fonte

Se duplicata reaparecer, o mecanismo de verificacao falhou e deve ser corrigido. A estrategia de gravacao nao esta em discussao.

### Decisoes
* **004 itera janela 2021-2026 direto, sem depender de ANOS_PROCESSAR** → O notebook cuja funcao e descobrir que a CVM mudou nao pode receber a lista de quem ja assumiu que nada mudou. Quebra a circularidade
* **Deteccao ganha terceiro estado, comparando o `Last-Modified` do `_metadata.json` da landing contra o `last_modified_cvm` do `controle_ingestao`** → Leitura local, sem rede. Cria o estado "processado mas a fonte mudou" que antes nao existia
* **`get_anos_com_atualizacao_cvm` removida de vez** → Fazia HTTP em contexto de execucao. `verificar_arquivo_existe_cvm` tambem removida (unica chamadora era a funcao acima)

### Implementado
* `config_parametros`: `get_novos_anos_para_processar` reescrita com 3 estados: (1) nunca processado, (2) fantasma (SUCCESS sem dados), (3) republicado (`_metadata.json` diverge do controle). Query do controle agora inclui `last_modified_cvm` no select. `anos_processados` usa `.unique()` para dedup
* `config_parametros`: funcoes `get_anos_com_atualizacao_cvm` e `verificar_arquivo_existe_cvm` removidas. Import `json` adicionado
* `config_parametros`: comentario de `get_anos_para_processar_inteligente` atualizado de "sem HTTP" para "leitura local, sem HTTP — republicacao detectada via _metadata.json"
* `004_verificacao_diaria_landing`: celula de inicializacao substitui `inicializar_anos_processar()` por `range(ano_atual - JANELA_ANOS_RELEVANTE, ano_atual + 1)` direto
* Validacao: 004 executou 2x (04:08 e 04:16 UTC) com SUCCESS, sem o TypeError anterior. Dados de 2021-2026 consistentes entre `_metadata.json` e `controle_ingestao`. Nenhum falso positivo

### Entrada retroativa
A volta de 101 e 102 para APPEND-ONLY ocorreu em data nao registrada, entre 10/08 e 19/09. A documentacao so foi alinhada ao codigo em 19/09. Registrado aqui para que o historico nao aparente salto de DELETE+APPEND direto para "doc corrigida".

### Key Insight
Decisao registrada como estrategia nao sobrevive ao primeiro bug, porque um bug e um argumento e "usamos X" nao e. Invariante sobrevive: ele diz o que nao pode ser sacrificado e transforma o bug em "o mecanismo falhou, conserte o mecanismo". Duas vezes o mesmo mecanismo de verificacao de `Last-Modified` foi removido por motivo pequeno, e nas duas a arquitetura perdeu capacidade sem que a perda ficasse registrada. Mecanismo que sustenta invariante precisa de teste, senao ele some em silencio e o desenho sem ele deixa de fazer sentido.

---

## 19/09/2026 - Normalização de Escala Monetária e Widget MODO_DEV

### Contexto
Avaliação da Silver revelou que `VL_CONTA` mantinha duas escalas sem normalização: ~540 empresas em MIL (milhares) e ~15 em UNIDADE (reais). Comparar ou somar valores entre empresas sem normalizar gera resultados errados por fator de 1000x. A mesma sessão corrigiu o padrão de inicialização de anos, que usava lista hardcoded.

### Decisões
* **Normalizar na Silver, não na Gold** → Silver é a camada de padronização; deixar para Gold exigiria que todo consumidor downstream verificasse ESCALA_MOEDA
* **Widget MODO_DEV em vez de hardcoded** → `dbutils.widgets.get('MODO_DEV')` permite reprocessar todos os anos em dev sem alterar código; default False é seguro para jobs
* **`get_anos_disponiveis_cvm()` em vez de lista fixa** → Função existente retorna 2010-ano corrente dinamicamente; lista hardcoded fica obsoleta ao adicionar novo ano
* **Preservar ESCALA_MOEDA** → Coluna mantida para rastreabilidade; Bronze preserva valor original

### Implementado
* Notebooks 201, 202, 203 (Silver): normalização `when(ESCALA_MOEDA == "MIL", VL_CONTA * 1000).otherwise(VL_CONTA)` após cast de tipos
* Notebooks 101-203 (6 notebooks): widget `MODO_DEV` na célula de inicialização — `False` por default (job/produção), `true` via widget UI para reprocessamento em dev
* Notebooks 201, 202, 203: separação de imports em célula dedicada, guardrail `raise` na captura de `ANOS_PROCESSAR`, títulos de células corrigidos
* Validação: Petrobras (MIL) 497.549.000 → 497.549.000.000 (x1000); CELPAR (UNIDADE) 80.854.699 mantido
* Reprocessamento completo: anos 2021-2026 normalizados nas três tabelas Silver

### Key Insight
Hardcoded parece inofensivo no momento da escrita mas é dívida técnica silenciosa — uma lista de anos funciona hoje e quebra silenciosamente quando um novo ano é adicionado. Widget com fallback dinâmico elimina a classe inteira de problema: o desenvolvedor não precisa saber quais anos existem, e o job não precisa receber parâmetro para funcionar corretamente.

---

## 📅 19/09/2026 - Correção de Loop Multi-célula, Guardrail Silver e Refatoração da Detecção

### Contexto
Pipeline Bronze apresentava lacunas irrecuperáveis: DRE Bronze só tinha 2024-2026 (faltava 2021-2023), Silver marcava SUCCESS com 0 linhas quando Bronze falhava, e o orquestrador fazia HTTP para a CVM dentro do job de execução — lento e responsabilidade do job diário. Análise revelou três bugs estruturais e discrepâncias entre documentação e código.

### Decisões
* **Consolidar loop multi-célula em célula única (101, 102)** → O Databricks executava o loop só na célula de extração; transformação/escrita rodavam uma vez com a última iteração. Padrão correto já existia no BPP (103)
* **Implementar guardrail Silver em 201, 202, 203** → Bronze vazia → skip sem SUCCESS → nunca cria estado irrecuperável. Guardrail já estava documentado em guardrails.md mas não implementado
* **Remover HTTP da CVM da detecção** → `get_anos_com_atualizacao_cvm` não é mais chamado por `get_anos_para_processar_inteligente`. Busca por arquivos novos é responsabilidade do job diário
* **Remover orquestrador do job semanal** → Cada notebook Bronze já chama `inicializar_anos_processar()` independentemente; orquestrador era redundante e fazia HTTP lento. Job agora: Bronze em paralelo → Silver respectivo
* **Adicionar fontes Silver na detecção** → `inicializar_anos_processar()` agora consulta 6 fontes (3 Bronze + 3 Silver). Antes só consultava Bronze; Silver nunca detectava anos faltantes
* **Dupla checagem na detecção** → `get_novos_anos_para_processar` verifica dados reais na tabela destino (não confia só no SUCCESS do controle). Anos "fantasma" (SUCCESS sem dados) são reprocessados

### Implementado
* Bronze 101/102: loop multi-célula consolidado em célula única (padrão BPP)
* Silver 201/202/203: guardrail `count_bronze == 0 → skip` implementado
* config_parametros: `get_anos_com_atualizacao_cvm` removido da detecção
* config_parametros: `fontes_config` expandido de 3 para 6 fontes (Bronze + Silver)
* config_parametros: `get_novos_anos_para_processar` verifica dados reais via `FONTE_TABELA_DESTINO`
* Job 890867014997453: task orquestrador removida; Bronze tasks sem dependência
* Validação final: Bronze e Silver com 2021-2026 completos em todas as 6 tabelas

### Key Insight
A "inteligência" do pipeline era frágil porque confiava em flags de controle sem verificar o estado real dos dados. Silver marcava SUCCESS com 0 linhas e o orquestrador nunca reprocessava — criando buracos irrecuperáveis. Princípio corrigido: verificação é sempre feita "na tabela", não só via flag do controle.

---

## 📅 19/09/2026 - Auditoria de Jobs, Versionamento e Bug Off-by-One

### Contexto
Após configuração e teste dos jobs diário (348419458655416) e semanal (890867014997453), foi necessário esclarecer responsabilidades dos notebooks de ingestão (003 vs 004), confirmar que o versionamento Bronze→Silver funciona corretamente, e investigar discrepância entre configuração de janela temporal (5 anos) e resultado observado (3 anos processados).

### Decisões
* **003_download permanece como notebook de teste/CI** → Usado apenas por jobs DAB ([dev], [CI], [proj_cvm_ci]); jobs de produção (diário/semanal) não o referenciam. Manter como está.
* **Não alterar mais os jobs** → Jobs diário e semanal estão configurados, testados e validados. Decisão de congelar configuração.
* **Bug off-by-one na janela temporal NÃO corrigido agora** → `JANELA_ANOS_RELEVANTE = 5` gera 6 anos na prática (`ano_atual - 5` inclui ano_atual, totalizando 6). Decisão do usuário: não corrigir neste momento.
* **Versionamento Bronze→Silver confirmado correto** → Bronze grava com APPEND (preserva histórico de versões); Silver aplica Window Function (`PARTITION BY chave_natural ORDER BY _versao_ingestao DESC`, `row_number() == 1`) para ler apenas a versão mais recente.

### Implementado
* Mapeamento completo de jobs ativos no workspace: 2 de produção (diário/semanal via UI) + 4 de teste/CI (via DAB)
* Confirmado que 003_download é referenciado apenas em `resources/jobs/job_pipeline_cvm.yml` (DAB), nunca nos jobs manuais
* Confirmado fluxo de versionamento: Bronze adiciona `_versao_ingestao`, `_last_modified_cvm`, `_ingest_ts` → Silver filtra versão mais recente → grava com REPLACE WHERE por ano
* Bug documentado mas não corrigido: `ano_inicio_janela = ano_atual - JANELA_ANOS_RELEVANTE` deveria ser `ano_atual - JANELA_ANOS_RELEVANTE + 1` para gerar exatamente 5 anos

### Key Insight
Separar jobs de teste (DAB/CI) de jobs de produção (manuais via UI) é uma estratégia válida, mas exige documentação clara de qual notebook serve qual propósito — sem isso, notebook 003 parece redundante quando na verdade atende um contexto diferente (validação de código vs execução de dados).

---

## 📅 23/08/2026 - CI/CD e Testes Automatizados

### Contexto
Pipelines de dados sem CI automático dependem de disciplina manual para manter qualidade. Implementações locais (máquina pessoal) de GitHub Actions e testes unitários já validadas e commitadas, agora sincronizadas via pull para o workspace Databricks.

### Decisões
* **GitHub Actions para CI** → Workflow `.github/workflows/ci.yml` executa linting e testes automaticamente a cada push/PR, garantindo qualidade contínua sem intervenção manual
* **Ruff para linting e formatação** → Ferramenta moderna (escrita em Rust, extremamente rápida) substitui Flake8/Black/isort com configuração unificada em `ruff.toml`
* **pytest para testes unitários** → Cobertura inicial em `test_config_parametros.py` valida funções críticas de configuração (mapeamento de demonstrações, anos disponíveis, colunas de metadados)
* **Badge de status no README** → Indica visualmente saúde do CI na landing page do repositório

### Implementado
* Workflow CI (`.github/workflows/ci.yml`):
  - Job 1: Lint com Ruff (verificação de estilo, imports, complexidade)
  - Job 2: Testes com pytest (execução de suite unitária)
  - Trigger: push e pull requests para branch main
* Configuração Ruff (`ruff.toml`):
  - Line length 120 caracteres
  - Regras habilitadas: pycodestyle, pyflakes, isort, complexity
  - Exclusões: `.git`, `.databricks`, `__pycache__`, `.old`
* Testes unitários (`tests/test_config_parametros.py`):
  - 52 linhas, cobertura de 4 funções críticas do módulo de configuração
  - Valida mapeamento DRE/BPA/BPP, lista de anos 2021-2025, estrutura de colunas de controle
* Ajustes em `config_parametros.py`:
  - Refatoração para conformidade com regras de linting
  - Melhorias de legibilidade (45 linhas modificadas)
* Atualização `.gitignore`:
  - Exclusão de arquivos de cache Python (`__pycache__`, `.pytest_cache`)
  - Exclusão de diretórios Databricks (`.databricks`, `config`)

### Key Insight
CI garante que lint e testes rodem sem depender de disciplina manual a cada push. GitHub Actions é gratuito para repositórios públicos (2000 minutos/mês), eliminando barreira de custo. Badge verde no README sinaliza que o pipeline passa nos testes antes de qualquer execução. A diferença entre código com e sem CI não está na lógica de negócio — está na garantia automatizada de que regressões são detectadas antes de chegar à produção.

---

## 📅 24/08/2026 - Testes de Integração E2E

### Contexto
Testes unitários (pytest) validam módulos isolados, mas não garantem que o pipeline completo funciona ponta a ponta. Testes de integração que rodam no Databricks real — não apenas mocks locais — validam que o pipeline é executável em ambiente produtivo.

### Decisões
* **Pasta dedicada `06_testes/`** → Separação clara entre testes unitários (pytest local em `tests/`) e testes de integração E2E (notebooks Databricks executados no workspace)
* **Schemas isolados de teste** → Sufixo `_test` nos schemas (`bronze_cvm_dfp_test`, `silver_cvm_dfp_test`) evita poluir dados de produção durante testes
* **Workflow GitHub Actions manual** → Trigger `workflow_dispatch` (não automático) para controlar consumo de DBUs — testes E2E são executados sob demanda, não a cada push
* **Job dedicado no Databricks** → `[CI] Testes de Integração - Pipeline CVM` executa notebooks Bronze+Silver em ano específico (2010, volume mínimo) com 5 validações de qualidade
* **Badge de status no README** → Indicador visual de saúde dos testes de integração, complementando badge de CI/lint

### Implementado
* Notebooks de teste (`06_testes/`):
  - `criar_schemas_teste.py`: Cria schemas isolados com sufixo configurável
  - `test_integracao_dre.py`: Valida pipeline DRE E2E (Bronze existe, Silver existe, contagens batem, PKs únicas, metadados populados)
  - `TEMPLATE_github_workflow.yml`: Template para referência
* Workflow GitHub Actions (`.github/workflows/testes_integracao.yml`):
  - Deploy do bundle antes de rodar testes (garante código atualizado)
  - Disparo do job via Databricks CLI
  - Aguarda conclusão e reporta status (timeout 30min)
* Job Databricks criado: ID 176285066429591 (`[CI] Testes de Integração - Pipeline CVM`)
* Target `ci` configurado no `databricks.yml` com `schema_prefix: proj_cvm_ci`
* README atualizado com instruções de configuração de secrets (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`)

### Key Insight
Testes de integração E2E no Databricks real (não mocks) são o diferencial entre "código que parece funcionar" e "pipeline validado em produção". Schemas isolados com sufixo evitam contaminar dados reais — padrão essencial para ambientes corporativos onde teste e produção compartilham workspace. Workflow manual (não automático) equilibra validação rigorosa com controle de custo: DBUs são consumidos apenas quando necessário, não a cada commit.

---

## 📅 19/08/2026 - Refactor Silver: DELETE+APPEND → REPLACE WHERE

### Contexto
Camada Silver usava DELETE WHERE ano + APPEND para idempotência por período. Problema: janela entre as duas operações não é atômica — falha após o DELETE deixa a partição vazia até o APPEND concluir. Em caso de interrupção (erro, timeout, reschedule), dados da partição ficam perdidos até reprocessamento manual.

### Decisões
* **Migrar para REPLACE WHERE** → Delta Lake garante substituição atômica (all-or-nothing) na partição — operação falha completamente ou sucede completamente, sem estado intermediário visível
* **Remover .distinct() redundante** → Bronze idempotente já garante 1 versão por ano; distinct() na Silver é redundante e adiciona custo desnecessário
* **Limpar comentários desatualizados** → Células markdown e documentação técnica contradiziam código (descreviam DELETE+APPEND, código usava REPLACE WHERE)

### Implementado
* Notebooks Silver (201_cvm_dfp_dre, 202_cvm_dfp_bpa, 203_cvm_dfp_bpp):
  - Código já usava REPLACE WHERE (refactor anterior)
  - Comentários markdown atualizados: "DELETE WHERE + APPEND" → "REPLACE WHERE (substituição atômica por período)"
  - 203: Removida chamada .distinct() redundante do pipeline de transformação
* Documentação de metadados (099_ddl_table_comments):
  - 3 tabelas Silver (201_dre_dfp, 202_bpa_dfp, 203_bpp_dfp): "Processamento: DELETE+APPEND incremental" → "Processamento: REPLACE WHERE (substituição atômica por período)"
* Documentação técnica (arquitetura.md):
  - Seção Silver atualizada: estratégia de gravação REPLACE WHERE documentada com explicação de atomicidade
  - 3 ocorrências corrigidas: pipeline, características técnicas, resumo da estratégia

### Key Insight
REPLACE WHERE é atomic replacement — Delta Lake torna a operação all-or-nothing na partição especificada, eliminando completamente a classe de falha do DELETE+APPEND (partição vazia entre DELETE e APPEND) sem adicionar complexidade. Operação crítica para pipelines de produção onde consistência de dados durante falhas é requisito não-negociável. DELETE+APPEND expõe janela de vulnerabilidade; REPLACE WHERE fecha essa janela por design.

---

## 📅 19/08/2026 - Migração de Deploy: Job Manual → Databricks Asset Bundle (DABs)

### Contexto
O Job `Pipeline CVM - DFP` era criado e mantido manualmente pela interface do Databricks, sem versionamento de sua configuração (tasks, schedule, notificações) no Git. Mudanças feitas na UI não deixavam rastro no repositório.

### Decisões
* **Adotar o job existente via bundle, não recriar** → `databricks bundle deployment bind pipeline_cvm_completo 661897477878521` vincula o bundle ao job já existente, preservando histórico de execuções e evitando duplicação
* **Compute serverless obrigatório** → o workspace não suporta cluster clássico; os 8 blocos `new_cluster` originais do YAML causavam falha de deploy (`Only serverless compute is supported`) e foram removidos
* **Schedule mantido pausado** → `pause_status: PAUSED`, ativação manual futura

### Implementado
* `databricks.yml` (raiz) e `resources/jobs/job_pipeline_cvm.yml` criados, definindo o job como código
* Job vinculado ao id `661897477878521` existente via bind, sem criar job duplicado
* Deploy validado (`databricks bundle deploy --target dev`) com as 8 tasks apontando para os notebooks reais do projeto

### Key Insight
Job gerenciado por bundle passa a executar cópias dos notebooks sincronizadas para `.bundle/<nome>/<target>/files/`, não os arquivos originais do projeto diretamente — editar um notebook sem rodar `bundle deploy` depois não afeta a próxima execução do job. Esse desacoplamento entre "arquivo que se edita" e "arquivo que executa" é a mudança operacional mais importante da migração.

---

## 📅 17/08/2026 - Correção EDA: Premissa Oculta em Validação Hierárquica

### Contexto
Análise exploratória EDA_001_analise_dre_silver continha erro sutil de premissas ocultas: célula 24 descobriu amostra válida (WLM, Q4/2025, PENÚLTIMO, DF Consolidado) com contas filhas de 3.01.*, mas célula 28 (validação hierárquica) reescreveu os filtros SQL manualmente — omitindo ORDEM_EXERC e GRUPO_DFP na CTE contas_filhas e no JOIN. Violação da frente "PREMISSAS OCULTAS" da skill revisao-codigo-quatro-frentes: validação assumiu estar testando a mesma amostra descoberta, mas filtros divergentes criaram risco de validar fatia diferente dos dados. Detectado por revisão externa.

### Decisões
* **Herdar filtros da descoberta** → Célula de validação deve replicar TODOS os filtros da célula de descoberta (CNPJ_CIA, ANO, TRIMESTRE, ORDEM_EXERC, GRUPO_DFP)
* **Corrigir CTE e JOIN** → Adicionar ORDEM_EXERC e GRUPO_DFP no SELECT da CTE conta_pai, na CTE contas_filhas (GROUP BY), e nas condições do JOIN
* **Documentar como exemplo de premissa oculta** → Caso clássico de validação que assume estar testando amostra X mas silenciosamente testa amostra Y

### Implementado
* Célula 28 (VALIDAÇÃO DE INTEGRIDADE HIERÁRQUICA) corrigida:
  - CTE conta_pai: SELECT adiciona ORDEM_EXERC, GRUPO_DFP
  - CTE contas_filhas: GROUP BY adiciona ORDEM_EXERC, GRUPO_DFP
  - JOIN: Condições adicionais ON p.ORDEM_EXERC = f.ORDEM_EXERC AND p.GRUPO_DFP = f.GRUPO_DFP
* Validação executada com sucesso — resultado permanece correto (2 contas, 0% divergência), mas código agora estruturalmente robusto

### Key Insight
Retranscrição manual de filtros entre células de descoberta e validação é antipadrão — cria superfície para divergência silenciosa ("dois números deveriam ser idênticos, mas divergiram"). Mesmo quando resultado numérico não diverge (neste caso ambos cenários retornaram 2 contas), erro estrutural permanece: em outro contexto (outra empresa/período), filtros incompletos poderiam agregar múltiplas combinações (PENÚLTIMO + ÚLTIMO, múltiplas demonstrações) e declarar "integridade validada" quando na verdade validou amostra diferente. Princípio: validações devem herdar valores descobertos via referências (variáveis, CTEs compartilhadas) ou garantir correspondência exata de filtros — nunca assumir que retranscrição manual preserva identidade da amostra.

---

## 📅 16/08/2026 - Guardrails Operacionais: Processamento Granular por Período

### Contexto
Notebooks Bronze processavam anos sequencialmente sem isolamento de falhas — erro em um período interrompia toda a execução, perdendo trabalho dos anos já processados. Faltava rastreabilidade: execuções não registravam quais períodos tiveram sucesso/falha.

### Decisões
* **Try-except granular por ano** → Falha isolada em um período não interrompe processamento dos demais
* **Rastreamento de execução** → Lista `anos_sucesso` registra períodos processados com sucesso
* **Relatório final consolidado** → Exibe resultado completo ao fim (sucessos, falhas, totais processados)

### Implementado
* Notebooks 101_cvm_dfp_dre, 102_cvm_dfp_bpa, 103_cvm_dfp_bpp:
  - Try-except envolvendo extração/transformação/carga por ano
  - `anos_sucesso.append(ano)` após carga bem-sucedida
  - Relatório final: contadores + listas de anos processados/falhados
* Pipeline executa até o fim mesmo com falhas parciais, permitindo diagnóstico granular

### Key Insight
Processamento granular com isolamento de falhas permite diagnosticar períodos específicos problemáticos sem perder trabalho dos períodos bem-sucedidos. Padrão essencial para pipelines batch que processam múltiplos períodos independentes — cada período é uma unidade isolada de trabalho.

---

## 📅 15/08/2026 - Separação Arquitetural: Skills como Projeto Independente

### Contexto
Projeto CVM cresceu com frameworks técnicos reutilizáveis (nomenclaturas, estrutura notebooks, revisão código 4 frentes, resiliência operacional, arquitetura medalhão, Unity Catalog, protocolo atualização) armazenados em `.agent_instructions/` local. Problema: **skills são padrões universais de mercado (Tipo 1 - Conceitual)**, não implementação específica do CVM (Tipo 2 - Projeto). Acoplamento viola princípio de separação de contexto: frameworks entre projetos não devem estar presos a um único projeto.

### Decisões
* **Criar projeto `databricks-genie-skills`** → Projeto independente dedicado a investigação técnica (troubleshooting do Skill Registry, análise de causa raiz) + frameworks reutilizáveis
* **Mover skills para `/Users/<user>/.assistant/skills/`** → Source única, disponível globalmente para todos os projetos no workspace
* **Limpar CVM de skills locais** → `.agent_instructions/` movida para `_old/` (histórico, não versionada no Git)
* **Atualizar documentação CVM** → Remover referências a skills locais, adicionar ponteiro para databricks-genie-skills como fonte de padrões técnicos

### Implementado
* Projeto `databricks-genie-skills` criado:
  - README.md (ID: 4368132372133209) com visão geral, investigação técnica completa (INVESTIGATION_LOG.md)
  - 7 skills em `.assistant/skills/`: nomenclaturas, estrutura-notebooks, resiliencia-operacional, revisao-codigo-quatro-frentes, unity-catalog, protocolo-atualizacao, escolha-sql-pyspark
  - Decisões arquiteturais em `.project/decisoes.md` (ID: 1929315116616197, não versionado)
* Documentação CVM atualizada:
  - `evolucao_projeto.md`: Entrada cronológica registrando separação
  - `README.md`: Removidas referências a `.agent_instructions/` local
  - `arquitetura.md`: Atualizado para apontar databricks-genie-skills como fonte de padrões
* `.agent_instructions/` movida para `_old/.agent_instructions/` (já estava no .gitignore)

### Key Insight
Separação de contexto não é organização de pastas — é **arquitetura de conhecimento**. Skills (Tipo 1 - Conceitual) são frameworks universais, devem ser fonte única entre projetos; implementações específicas (Tipo 2 - Projeto) evoluem com cada projeto; histórico de decisões (Tipo 3 - Operacional) documenta o porquê. Acoplar skills ao CVM criava dependência artificial: próximo projeto precisaria duplicar skills ou importar pasta de outro projeto. Separação permite reutilização limpa e evita acoplamento entre frameworks universais e implementação específica de um único projeto.

---

## 📅 10/08/2026 - Expansão de Demonstrações: BPP (Balanço Patrimonial Passivo)

### Contexto
Após implementação bem-sucedida de DRE (101/201) e BPA (102/202), expansão natural do pipeline para incluir BPP (Balanço Patrimonial Passivo). BPP é a terceira demonstração financeira essencial da CVM (junto com DRE e BPA), completando a visão do Balanço Patrimonial (Ativo + Passivo). Fonte CVM fornece arquivo único com múltiplas demonstrações - mesma estrutura de ingestão se aplica a BPP.

### Decisões
* **Criar notebooks 103/203 BPP** → Seguindo padrão de rastreabilidade estabelecido (103 Bronze, 203 Silver) e nome base idêntico entre camadas
* **Replicar estrutura BPA** → BPP tem estrutura análoga ao BPA (demonstração de posição patrimonial), adaptação direta do padrão já validado
* **Manter consistência de pipeline** → Mesmas validações, logging estruturado e tratamento de erros granular aplicados em DRE/BPA

### Implementado
* Notebooks criados:
  - `103_cvm_dfp_bpp` (Bronze, ID: 2152724235953208) → Tabela `proj_cvm_01_bronze.103_bpp_dfp`
  - `203_cvm_dfp_bpp` (Silver, ID: 2152724235953207) → Tabela `proj_cvm_02_silver.203_bpp_dfp`
* Estrutura técnica implementada:
  - Bronze: Ingestão idempotente (DELETE WHERE ano + APPEND), versionamento (_versao_ingestao, _last_modified_cvm, _ingest_ts)
  - Silver: Filtro de versão mais recente, transformações de tipo, DELETE WHERE ano + APPEND
  - Logging estruturado por ano, try/except granular (falha isolada), validação de pré-requisitos
* Documentação atualizada: README.md (estrutura + status), arquitetura.md (tabelas Bronze/Silver)

### Key Insight
Padrão de rastreabilidade (101→201, 102→202, 103→203) permite identificação visual imediata do fluxo entre camadas: mudança de primeiro dígito indica camada, nome base idêntico garante relacionamento. Expansão de demonstrações segue estrutura modular - cada nova demonstração replica padrão sem reinventar arquitetura.

---

## 📅 09/08/2026 - Reestruturação de Pastas: Ordem Lógica EDA antes de Apoio

### Contexto
Decisão de implementar BPP (Balanço Patrimonial Passivo) antes de EDA (Exploratory Data Analysis - Análise Exploratória de Dados) revelou necessidade de pasta dedicada para análises exploratórias. Estrutura original tinha `04_apoio/` logo após camadas medalhão, mas análises exploratórias fazem parte do **fluxo de dados** (dados → exploração → decisão), enquanto apoio é infraestrutura auxiliar. Numeração de pastas deve refletir ordem cronológica: análises acontecem depois dos dados (01/02/03) mas antes da infraestrutura (DDL, orquestrador, config).

### Decisões
* **Criar `04_exploracao/`** → Pasta para notebooks de EDA (um por fonte: eda_dre, eda_bpa, eda_bpp + notebook de análises cruzadas)
* **Renomear `04_apoio/` → `05_apoio/`** → Infraestrutura vem depois do fluxo de dados na ordenação lógica
* **Atualizar todas as referências** → Paths `%run` e tasks de Jobs orquestradores devem refletir nova numeração

### Implementado
* Pasta `04_exploracao/` criada
* Pasta `04_apoio/` renomeada para `05_apoio/`
* Notebooks 101, 102, 201, 202: Paths `%run ../04_apoio/config_parametros` → `../05_apoio/config_parametros` atualizados
* Job 661897477878521 (Pipeline CVM - DFP): 5 tasks atualizadas (orquestrador, DDL, download, table_comments apontando para `05_apoio/`)
* Documentação atualizada: `arquitetura.md` (seção Pastas + 11 referências), `README.md` (árvore de diretórios)

### Key Insight
Numeração de pastas não é cosmética — comunica visualmente a sequência lógica do pipeline. Colocar "apoio" (infraestrutura) antes de "análises exploratórias" (fluxo de dados) inverte a ordem conceitual. Reestruturação teve impacto cascata: 4 notebooks + 1 job + 2 docs. Auditar impactos ANTES de renomear (via `grep -r` + checklist de assets afetados) evita quebras silenciosas em execução.

---

## 📅 08/08/2026 - Correção de Parsing: Células language: run vs python

### Contexto
Após resolução do erro OSError no `%run ./config_parametros`, pipeline falhou novamente em runs 947286305660001 e 429215309554501. Novo erro diferente: `"Failed to parse %run command: string matching regex expected but '#' found"` nos notebooks Bronze (101_cvm_dfp_dre, 102_cvm_dfp_bpa). Causa raiz: células com `language: run` contendo código Python adicional após o comando `%run`. Databricks rejeita isso — células `run` aceitam APENAS o comando `%run`, nada mais (nem comentários). Progresso importante: task `download_cvm_landing` PASSOU pela primeira vez, confirmando que a correção anterior de path relativo estava correta.

### Decisões
* **Mudar células para `language: python`** → Quando célula tem `%run` + código Python adicional, tipo correto é `python` (não `run`)
* **Fallback robusto em ANOS_PROCESSAR** → Se detecção inteligente retornar lista vazia ou falhar, usar automaticamente últimos 5 anos (fallback de 2021-2026). Pipeline nunca falha por falta de anos.
* **Logs detalhados de inicialização** → Adicionar try/except + logs explícitos na detecção de anos para diagnosticar futuros problemas silenciosos

### Implementado
* Notebooks 101_cvm_dfp_dre e 102_cvm_dfp_bpa: Células de configuração mudadas de `language: run` para `language: python`
* Notebook 003_download_cvm_para_landing: Implementado fallback automático (últimos 5 anos) + logs detalhados de inicialização
* Primeira execução bem-sucedida de `download_cvm_landing` confirmada (run 429215309554501: DDL passou, download passou, Bronze falhou apenas por erro de parse)

### Key Insight
Células `language: run` são restritas — aceitam SOMENTE o comando `%run`, nenhum código adicional (nem comentários, nem imports, nem lógica). Para misturar `%run` com código Python, usar `language: python` que aceita magic commands. Databricks é estrito nisso porque células `run` são otimizadas para execução pura de notebook externo. Fallback robusto elimina classes de falha: pipeline sempre tem anos para processar, mesmo se detecção inteligente falhar silenciosamente (try/except que engole erro, tabela de controle inacessível, etc). Logs detalhados expõem problemas antes que virem falha de execução.

---

## 📅 08/08/2026 - Preparação Git: Documentação Portável e Anonimizada

### Contexto
Projeto pronto para versionamento público no GitHub após meses de desenvolvimento. Última etapa crítica antes do commit inicial: validação profunda de TODA a documentação para garantir portabilidade total e zero vazamento de informação pessoal. Documentação técnica polida é inútil se expõe caminhos do workspace ou identificação pessoal — caminhos hardcoded quebram portabilidade e impedem reprodução em ambiente novo.

### Decisões
* **Auditoria completa de referências** → Validar cada link, cada caminho, cada ID em todos os arquivos de documentação antes do commit irreversível
* **Anonimização de caminhos Databricks** → Substituir `/Workspace/Users/1pedro.osilva@gmail.com/...` por placeholders genéricos (`<user-email>`, `<caminho-absoluto>`)
* **Caminhos relativos nas especificações** → `/instrucoes/` (caminho absoluto workspace) → `.agent_instructions/` (caminho relativo Git)
* **Remoção de links internos Databricks** → Âncoras `#file-XXXXXX` não funcionam fora do workspace, substituir por referências textuais
* **Consistência de nomenclatura** → Nome da pasta mudou de underscore para hífen (`projeto_cvm_dados_financeiros` → `projeto-cvm-dados-financeiros`), corrigir em toda documentação

### Implementado
* **11 correções em 8 arquivos**:
  - 5 rodapés em `.agent_instructions/` (escolha_sql_pyspark, estrutura_notebooks, nomenclaturas, unity_catalog, protocolo_atualizacao)
  - 1 checklist interno (protocolo_atualizacao linha 197)
  - 4 caminhos absolutos anonimizados (evolucao_projeto × 2, arquitetura × 2)
  - 1 link morto removido (arquitetura linha 579: `#file-186477256358021`)
  - 2 nomes de pasta corrigidos (README, referencia_ids)
* **Validação final**: 0 referências a `/Users/1pedro`, 0 referências a `/instrucoes/`, 0 links internos Databricks
* **Commit inicial e push**: 25 arquivos limpos publicados no GitHub (4924 linhas), pasta `_old/` corretamente ignorada pelo `.gitignore`
* **Repositório público**: https://github.com/1pedroosilva/projeto-cvm-dados-financeiros

### Key Insight
Documentação para Git não é "documentação + versionamento" — é **documentação agnóstica de ambiente**. Cada caminho absoluto, cada âncora interna do workspace, cada referência pessoal quebra a promessa de portabilidade. Um clone limpo deve executar sem editar paths nem conhecer o workspace de origem. Anonimização não é "segurança extra", é requisito de portabilidade. Validação pré-commit (git status, .gitignore, conferência manual) evitou exposição de `_old/` — 30 segundos extras de conferência salvaram de push irreversível com arquivos sensíveis.

---

## 📅 05/08/2026 - Padronização de Formato: Notebooks em .py para Git Limpo

### Contexto
Projeto tinha notebooks em formatos mistos: alguns `.py` (Python Source), um `.ipynb` (Jupyter). Formato misto viola princípio básico de consistência. Mais importante: para pipelines versionados onde histórico git conta narrativa, `.ipynb` (JSON) polui diffs com metadata não-relevante (execution_count, outputs), tornando code review ilegível. Times que usam Databricks + CI padronizam em `.py` exatamente por isso: diff linha-por-linha, sem noise.

### Decisões
* **Padronizar TUDO em `.py`** → Converter apenas 1 arquivo inconsistente (menos trabalho, menos risco) vs manter 8 arquivos já validados em produção
* **Justificativa git-first** → Metadados do workspace (data criação, execution_count) não aparecem no Git; o histórico relevante é o de commits, não de execução
* **Atualizar `estrutura_notebooks.md`** → Substituir instrução `.ipynb` por `.py` com justificativa de diff limpo e padrão de mercado
* **Documentar decisão** → Registrar contexto completo (o porquê de `.py` > `.ipynb` para pipelines versionados) em vez de apenas "padronizar"

### Implementado
* Formato confirmado: 9 notebooks em `.py` (bronze: 101/102, silver: 201/202, apoio: 000/001/002/003/099)
* Especificação `estrutura_notebooks.md` → Nova seção "Formato de Arquivo" com justificativa git + proibição de `.ipynb`
* Documentação (README, arquitetura, evolucao) → Referências corrigidas para `.py` (estavam desatualizadas)

### Key Insight
Escolha de formato é decisão arquitetural, não detalhe técnico. `.ipynb` é superior para notebooks isolados (Jupyter, Colab), mas `.py` é superior para pipelines versionados. Razão: git não é ferramenta de backup, é ferramenta de narrativa — o critério é se o diff sozinho reconstrói a mudança. Metadata JSON responde errado. Em pipelines versionados, `.py` produz diffs limpos; `.ipynb` polui o histórico com metadata de execução. **Alerta pendente**: Histórico (27/07) registra falha `%run` + `.py` → antes de commitar, testar pipeline completo pra validar que `%run ./config_parametros` funciona ou confirmar se `exec(open())` é necessário.

---

## 📅 04/08/2026 - Padronização de Portabilidade: %run com Caminho Relativo

### Contexto
Todos os notebooks do pipeline carregavam `config_parametros.py` usando `open('/Workspace/Users/<user-email>/.../config_parametros.py') + exec()` com caminho absoluto hardcoded. Isso criava dois problemas críticos de portabilidade: (1) código quebra ao migrar para outro workspace/conta (novo e-mail = novo path), e (2) expõe identificação pessoal no código-fonte. Databricks fornece `%run` justamente para esse caso, com caminhos relativos que sobrevivem a mudanças de ambiente.

### Decisões
* **Substituir `open() + exec()` por `%run` com caminho relativo** → `%run ../04_apoio/config_parametros` (notebooks em bronze/silver) ou `%run ./config_parametros` (notebooks em apoio). Portabilidade total entre workspaces.
* **Atualizar especificação `estrutura_notebooks.md`** → Adicionar regra explícita proibindo caminhos absolutos/e-mail para carregamento de módulos compartilhados.
* **Corrigir `arquitetura.md`** → Seção "Importação de Módulos Python" reescrita com novo padrão e justificativa de portabilidade.

### Implementado
* 6 notebooks corrigidos:
  - `101_cvm_dfp_dre.ipynb`, `102_cvm_dfp_bpa.py` (bronze)
  - `201_cvm_dfp_dre.py`, `202_cvm_dfp_bpa.py` (silver)
  - `000_orquestrador_pipeline.py`, `003_download_cvm_para_landing.py` (apoio)
* Especificação `estrutura_notebooks.md` → Nova seção "Carregamento de Módulos Compartilhados" com padrão obrigatório e exemplos
* Documentação `arquitetura.md` → Seções "Configuração Centralizada" e "Padrões de Desenvolvimento" atualizadas

### Key Insight
Portabilidade não é "feature opcional" — é requisito de código profissional. Hardcoded paths com e-mail revelam código escrito "só para funcionar aqui e agora", não pensado para reprodução/migração. Caminhos absolutos com e-mail quebram ao migrar para outro workspace e expõem identificação pessoal desnecessariamente. Databricks oferece `%run` (namespace compartilhado, caminho relativo) exatamente pra isso — usar a ferramenta correta garante portabilidade entre ambientes.

---

## 📅 31/07/2026 - Auditoria Externa: Correção de Defasagem Spec-vs-Código

### Contexto
Revisão externa do código revelou **defasagem crítica entre documentação e implementação (gaps em pontos-chave)**. Diagnóstico: 8 achados técnicos, 4 críticos ou médios. A defasagem entre o que a documentação descrevia e o que o código fazia indicava que decisões técnicas não estavam refletidas na implementação — o gap foi mapeado, priorizado e fechado nos 4 achados críticos/médios.

### Decisões
* **Correção técnica imediata** → Atacar 4 achados críticos/médios prioritários antes de melhorias arquiteturais (Achados #1, #4, #6, #7)
* **Confrontação técnica independente** → Validar fatos (o que está escrito no código) mas questionar severidades e interpretações do auditor
* **Documentação honesta** → Registrar gap encontrado e corrigido (não esconder), princípio de que documentar lacunas e correções é mais útil que polimento que as omite
* **Adiar melhorias da Fase 2** → Achados #2 (dedupe por VERSAO), #3 (idempotência fraca), #5 (Auto Loader) ficam para ponderação posterior

### Implementado
* **Achado #1** (conflito de tipo DDL × cast): DDL Silver alterado de `VERSAO STRING, CD_CVM STRING` para `VERSAO INT, CD_CVM INT` (notebooks 001, células 5-6). Alinhamento com casts aplicados na transformação Silver. Razão: consistência de schema, não policy ANSI (análise técnica refinada)
* **Achado #7** (guardrail incompleto): `ST_CONTA_FIXA` adicionada em `COLUNAS_ESSENCIAIS_DRE` e `COLUNAS_ESSENCIAIS_BPA` (config_parametros.py). Coluna existia no DDL Bronze mas faltava no contrato de dados — risco de append failure ou coluna sempre NULL
* **Achado #4** (detecção de atualizações morta): DDL da tabela de controle alterado de `last_modified_cvm STRING` para `TIMESTAMP` (notebook 002). Função `get_anos_com_atualizacao_cvm` corrigida com except mais específico (AnalysisException separado). Comparação `datetime > str` causava TypeError silencioso — recurso nunca funcionou desde implementação
* **Achado #6** (count remanescente): `.count()` removido do notebook Bronze 101 (célula 6). Antipadrão que força materialização prematura, inconsistente com remoção anterior do Silver

### Key Insight
Auditoria externa identificou defasagem entre documentação e implementação antes que evoluísse em ambiente de produção. **Confrontar tecnicamente** (não aceitar passivamente) foi crítico: Achado #1 tinha razão certa mas explicação errada (não é policy ANSI, é consistência de schema); Achado #2 pode ser over-engineering se fonte não traz duplicatas; Achado #5 recomendava Auto Loader quando `spark.read.csv` resolve 90% sem complexidade de checkpoint. Validar fatos no código, questionar interpretações de impacto — auditor pode estar certo nos bugs mas errado nas severidades.

---

## 📅 03/08/2026 - Correção Estrutural: Bronze Idempotente (DELETE+APPEND)

### Contexto
Investigação revelou que Bronze acumulava duplicatas técnicas: 10 execuções do job = 10 cópias dos mesmos 30k registros (307k total), causando "Silver < Bronze" (30k vs 307k). Root cause: estratégia APPEND-ONLY sem validação. Primeira correção (validar `last_modified_cvm` antes de APPEND) era **pontual, não escalável** - gambiarra que dependia de "se tudo der certo". Usuário enfatizou: "Não fazer correções fora dos notebooks que são gambiarras para ruídos" e "criar código robusto e independente".

### Decisões
* **Bronze idempotente (DELETE WHERE ano + APPEND)** → Sempre 1 versão por ano, executar 10x = mesmo resultado. Sem dependência de validações externas, sem acúmulo de versões.
* **Silver simplificada** → Guardrail único: Bronze tem dados? SIM → processa, NÃO → pula. Sem validar "perda de 95%" (problema da Bronze, não Silver).
* **Window Function removida da Silver** → Bronze idempotente = sempre 1 versão, deduplicação desnecessária.
* **Remover notebook separado de limpeza** → Gambiarra pontual. Bronze auto-corretiva elimina necessidade.
* **Documentação completa seguindo protocolo** → Registrar mudança arquitetural em `evolucao_projeto.md` + atualizar `arquitetura.md`.

### Implementado
* **101_cvm_dfp_dre** (célula 5): DELETE WHERE ano + APPEND. `_versao_ingestao` fixo em 1. Sem validação de `last_modified_cvm`.
* **102_cvm_dfp_bpa** (célula 5): Mesma lógica idempotente aplicada.
* **201_cvm_dfp_dre** (célula 4): Guardrail único (Bronze tem dados?). Window Function removida.
* **202_cvm_dfp_bpa** (célula 4): Mesma simplificação.
* **Notebook 999 deletado**: Limpeza one-time era gambiarra. Idempotência resolve na origem.
* **guardrails.md criado**: Documentação separada de validações Bronze/Silver (condições, fluxos, erros).
* **arquitetura.md atualizado**: Seções Bronze/Silver refletem estratégia idempotente, referência a guardrails.md.
* **README.md atualizado**: Árvore de diretórios + referência a guardrails.md.

### Key Insight
**Idempotência > Guardrails defensivos**. Validar "se arquivo mudou" é gambiarra - se bug introduzir duplicatas, ficam lá. DELETE WHERE ano + APPEND é **auto-corretivo**: bugs futuros não acumulam lixo, rodar 10x = rodar 1x. Simplicidade estrutural elimina necessidade de lógica defensiva. "Silver < Bronze" era sintoma de Bronze mal projetada, não problema da Silver.

---

## 📅 31/07/2026 - Limitação Delta Lake: ALTER COLUMN TYPE Não Suportado

### Contexto
Após corrigir DDL (INT/TIMESTAMP), tentamos aplicar schema migration via `ALTER TABLE ... ALTER COLUMN ... TYPE` para preservar metadados de criação (`created_time`, histórico Delta). Delta Lake rejeitou: `NOT_SUPPORTED_CHANGE_COLUMN`. Descobrimos que Delta Lake **não permite** mudar tipo de coluna existente (Parquet é imutável, requereria reescrever todos arquivos).

### Decisões
* **DROP + CREATE como única solução real** → Delta não suporta ALTER TYPE; CTAS (Create Table As Select) também cria nova tabela, perde metadados igualmente
* **Tradeoff consciente: schema correto > metadados** → Reprodutibilidade em ambiente novo pesa mais que preservar `created_time` de tabelas existentes
* **Função de migration idempotente** → Adicionada `apply_schema_migration_if_needed()` no DDL que tenta ALTER (ambiente novo: falha silenciosamente, CREATE funciona; ambiente antigo: reporta limitação)
* **Documentar limitação em código** → Comentários no notebook explicam que Delta não suporta ALTER TYPE, alinhando expectativas

### Implementado
* Notebook 001: Célula de migration adicionada (tenta ALTER TABLE, detecta NOT_SUPPORTED_CHANGE_COLUMN)
* Drop manual: Tabelas Silver (201, 202) e Controle dropadas via SQL
* Job re-executado: Tabelas recriadas com schema correto (VERSAO/CD_CVM INT, last_modified_cvm TIMESTAMP)
* Dados preservados: Bronze intacta (276k DRE, 295k BPA), Silver reconstruída a partir de Bronze (30k DRE, 58k BPA)
* Run 39472409661291: SUCCESS, schema validado via DESCRIBE TABLE

### Key Insight
Delta Lake tem limitação arquitetural real: ALTER COLUMN TYPE não suportado (Parquet subjacente é imutável). Única solução é DROP+CREATE ou CTAS, ambas perdem metadados de criação. **Tradeoff de engenharia**: reprodutibilidade em ambiente novo (CREATE TABLE IF NOT EXISTS com schema correto funciona em clone do repo) pesa mais que preservação de `created_time` (relevante apenas em ambiente existente). Em ambiente com tabelas existentes, DROP+CREATE é executado em janela de manutenção documentada.

---

## 📅 31/07/2026 - Compatibilidade Spark Connect: Refatoração para Serverless

### Contexto
Pipeline falhando em execuções 213094734019502 e 1119125202764371. Três problemas raiz identificados:
1. Download para Landing Zone falhava com FileNotFoundError (Python open() não cria diretórios automaticamente)
2. Notebooks Bronze/Silver BPA falhavam com TypeError: 'NoneType' object is not iterable (ANOS_PROCESSAR não inicializado)
3. Restrições Spark Connect/Serverless bloqueiam acesso a filesystem local (/tmp)

### Decisões
* **Refatoração config_parametros.py** → ANOS_PROCESSAR não executa no import, função inicializar_anos_processar() com chamada explícita obrigatória
* **Download compatível com Spark Connect** → os.makedirs() antes de open(), gravação direta em Volume UC sem /tmp intermediário
* **Padrão de inicialização** → Todos notebooks devem chamar inicializar_anos_processar() após importar config

### Implementado
* config_parametros.py: Removida inicialização automática de ANOS_PROCESSAR, função inicializar_anos_processar() criada com lógica de override (env ou argumento explícito)
* Notebook 003_download_cvm_para_landing: Adicionado os.makedirs(ano_path, exist_ok=True) antes de gravar arquivo, download testado e validado (5 anos, total ~51 MB)
* Notebooks 102_cvm_dfp_bpa e 202_cvm_dfp_bpa: Adicionada chamada inicializar_anos_processar() após import de config
* Todos notebooks testados: ANOS_PROCESSAR corretamente inicializado como [2021, 2022, 2023, 2024, 2026]

### Key Insight
Spark Connect (Serverless Compute) tem restrições arquiteturais reais - bloqueia acesso a filesystem local (/tmp, paths fora de /Workspace) com LocalFilesystemAccessDeniedException. APIs Python padrão (open(), os.makedirs()) funcionam perfeitamente com Unity Catalog Volumes quando usadas diretamente, sem staging intermediário em /tmp.

---

## 📅 27/07/2026 - Padronização de Numeração: Conformidade com Especificações

### Contexto
Auditoria da pasta `04_apoio/` revelou numeração inconsistente: dois notebooks iniciando com `000_` (viola unicidade), uso de `999_` em vez do padrão de 3 dígitos para utilitários (`099_`), e documentação mencionando arquivos `.sql` inexistentes. Segundo `/especificacoes/nomenclaturas.md`, notebooks devem usar SEMPRE 3 dígitos obrigatórios (`XXX_`) com numeração sequencial única.

### Decisões
* **Padronização em 3 dígitos** → Todos os notebooks seguem `XXX_[nome_base]`, eliminando duplicidades e garantindo ordem lógica clara
* **Exclusão de config_parametros.py da numeração** → Arquivo de configuração/biblioteca não é notebook sequencial, não recebe número (padrão Python: utils.py, config.py sem numeração)
* **Atualização em cascata** → 8 arquivos impactados: 4 docs (README, arquitetura, evolucao_projeto, referencia_ids), 1 job (4 tasks), 3 notebooks (orquestrador + 2 bronze com comentários)

### Implementado
* Notebooks renomeados:
  - `000_ddl_create_tables` → `001_ddl_create_tables`
  - `001_ddl_controle_ingestao` → `002_ddl_controle_ingestao`
  - `002_download_cvm_para_landing` → `003_download_cvm_para_landing`
  - `999_ddl_table_comments` → `099_ddl_table_comments`
* Documentação atualizada: README.md, arquitetura.md, referencia_ids.md (duplicidade resolvida)
* Job 661897477878521: 4 tasks atualizadas com novos paths
* Código atualizado: orquestrador (print de log), notebooks bronze 101/102 (comentários)
* Estrutura final: `000_orquestrador` (coordenador), `001/002/003` (setup/ingestão sequencial), `099` (utilitário docs), `config_parametros.py` (sem número)

### Key Insight
Padronização de nomenclatura não é cosmética — elimina ambiguidade operacional (qual `000_` executar primeiro?), força ordem lógica visível, e reduz débito técnico documental. Inconsistências se propagam: 1 renomeação impactou 8 arquivos (docs + job + código). Auditorias periódicas de conformidade com `/especificacoes/` previnem débito técnico documental.

---

## 📅 27/07/2026 - Guardrails de Qualidade: Pipeline Robusto a Mudanças de Schema

### Contexto
20 execuções consecutivas falharam por mismatches de schema entre fonte CVM e DDL Bronze/Silver. Bugs incluíam: colunas extras não declaradas, colunas esperadas ausentes (DT_INI_EXERC em BPA), metadados técnicos com nomes incorretos (_ingest_date vs _ingest_ts), e performance degradada por counts forçando full table scans (Silver DRE levava 316s).

### Decisões
* **Guardrails de schema via validação + projeção** → Bronze valida entrada (`validar_e_projetar_schema()`) e rejeita schemas incompatíveis; Silver projeta explicitamente colunas do DDL (`.select()`), descartando extras
* **Contrato de dados explícito** → Listas `COLUNAS_ESSENCIAIS_DRE` e `COLUNAS_ESSENCIAIS_BPA` em `config_parametros.py` definem schema mínimo esperado
* **Schema BPA ajustado** → BPA não contém `DT_INI_EXERC` (snapshot de posição, não período como DRE). DDL Bronze/Silver BPA atualizados, tabelas recriadas
* **Remoção de counts informativos** → Eliminados 3 `.count()` em Silver DRE/BPA (logs sem propósito funcional)
* **Correção de metadados** → Notebook de comentários documentava coluna inexistente `_ingest_date`; corrigido para metadados reais (`_versao_ingestao`, `_last_modified_cvm`, `_ingest_ts`, `_source_file`)

### Implementado
* Guardrails implementados (detalhes em [guardrails.md](00_documentacao/tecnica/guardrails.md)): Função `validar_e_projetar_schema()` em `config_parametros.py`, aplicada em Bronze 101/102, projeção explícita em Silver 201/202
* Schema BPA: Coluna `DT_INI_EXERC` removida de listas, DDL Bronze (cellId: 3a1d99ba), DDL Silver (cellId: 2ec17487), notebook 202
* Notebook 999: Corrigido `_ingest_date` → metadados corretos, descrição de processamento corrigida ("APPEND incremental" não "TRUNCATE + APPEND")
* Job: Path do notebook de comentários corrigido (99 → 999)

### Key Insight
Guardrails (ver [guardrails.md](00_documentacao/tecnica/guardrails.md)) detectam mudanças de fonte automaticamente. Counts desnecessários são antipadrão: Silver DRE de 316s → 15s (-95%, 21x) apenas removendo logs informativos sem propósito funcional.

---

## 📅 27/07/2026 - Correção: Compatibilidade de Namespaces em Databricks

### Contexto
Jobs falhavam com erros de parsing em notebooks bronze (101, 102) e erro de FileNotFoundError no notebook de download (002). Células Python com `%run` + imports não funcionam; tentativas de usar `os.makedirs()` em Volumes UC geraram "Operation not supported".

### Decisões
* **Migração de %run para exec(open())** → `%run` só funciona com `.ipynb`, não com `.py`. Solução: `exec(open('<caminho-absoluto>/config_parametros.py').read())`
* **Uso exclusivo de dbutils.fs para Volumes UC** → `os.makedirs()` não é suportado em `/dbfs/Volumes/`. Usar apenas `dbutils.fs.mkdirs()` para criar diretórios
* **Simplificação de versionamento** → Removida lógica complexa de versionamento de arquivos; arquivos sobrescritos quando necessário
* **Namespace dual em Volumes** → Databricks expõe Volumes em dois namespaces: `/Volumes/` (dbutils.fs) e `/dbfs/Volumes/` (Python I/O)

### Implementado
* Notebooks 101 e 102: Corrigidas células de importação (tipo `run` → `python`, `%run` → `exec(open())`)
* Notebook 002: Removido `os.makedirs()`, simplificado fluxo de criação de diretórios e versionamento
* Importação de config: 3 notebooks ajustados com padrão `exec(open())`

### Key Insight
Databricks tem dois namespaces para Unity Catalog Volumes: `/Volumes/` (usado por dbutils.fs) e `/dbfs/Volumes/` (usado por Python built-in como open()). Operações de sistema de arquivos (mkdir, ls) devem usar dbutils.fs; operações de I/O (read/write) usam Python com `/dbfs/` prefix. Misturar namespaces ou usar módulos OS padrão (os.makedirs, shutil) resulta em "Operation not supported".

---

## 📅 27/07/2026 - Refatoração: Aplicação Rigorosa de DRY na Documentação

### Contexto
README.md e arquitetura.md continham 5 seções duplicadas (camadas Medalhão, Landing Zone, convenções de numeração, princípio DRY, estrutura de notebooks). Violação clara do princípio DRY aplicado ao código mas não à documentação. Causa raiz identificada: protocolo_atualizacao.md instruía explicitamente a colocar detalhes técnicos no README.

### Decisões
* **README como índice executivo** → Visão geral (105 linhas), estrutura, status alto nível, links para arquitetura.md
* **arquitetura.md como fonte única técnica** → TODOS os detalhes (camadas, schemas, convenções, estratégias, pipeline)
* **Correção do protocolo** → protocolo_atualizacao.md agora exige separação clara e exemplifica README (simples) vs arquitetura.md (detalhado)
* **Regra absoluta** → Se está em arquitetura.md, NÃO está em README.md (exceto link/referência)

### Implementado
* README.md: Redução de 170 → 105 linhas (38%), remoção de 5 seções duplicadas, nova seção "Documentação Técnica" com links
* protocolo_atualizacao.md: Nova seção "Princípio DRY na Documentação", instruções corrigidas em 8 cenários, exemplos práticos README vs arquitetura.md
* Zero informação perdida (tudo duplicado já existia em arquitetura.md)

### Key Insight
Protocolo de documentação é código que gera documentação. Se o protocolo não aplica DRY rigorosamente, gerações futuras vão duplicar informações independente da boa intenção. Meta-documentação (protocolo) precisa de revisão tão crítica quanto código de produção.

---

## 📅 23/07/2026 - Implementação Final de Padrões Arquiteturais

### Contexto
Notebooks Bronze e Silver tinham gaps críticos vs. padrões definidos anteriormente: download direto da CVM (ignorando Landing Zone), ausência de filtro de versionamento em Silver, estratégias incorretas de gravação (TRUNCATE, DELETE sem critério), e configuração descentral izada.

### Decisões
* **Landing Zone como origem única** → Bronze lê de UC Volume, nunca baixa diretamente (separação ingestão/transformação)
* **Versionamento append-only em Bronze** → Colunas `_versao_ingestao`, `_last_modified_cvm`, `_ingest_ts` + APPEND puro (histórico completo)
* **Filtro de versionamento em Silver** → Window Function (PARTITION BY chave natural, ORDER BY _versao_ingestao DESC, ROW_NUMBER = 1)
* **DELETE WHERE + APPEND em Silver** → Idempotência por período (ano), preserva dados de outros anos
* **Config centralizada obrigatória** → `%run config_parametros` em TODOS notebooks (DRY global)
* **Tabela de controle** → Registro de todas ingestões (fonte, ano, versão, timestamp, status)

### Implementado
* Notebooks 101/102 (Bronze DRE/BPA): Loop ANOS_PROCESSAR, leitura landing zone, append-only, registro controle
* Notebook 201 (Silver DRE): Filtro versionamento + DELETE WHERE + APPEND, remove colunas técnicas Bronze
* Notebook 202 (Silver BPA): Criado com padrão idêntico ao 201
* config_parametros.py: Corrigido TABELA_CONTROLE, URLs, status='SUCCESS'

### Key Insight
Versionamento é decisão arquitetural binária: ou Bronze é append-only + Silver filtra versão mais recente, OU Bronze é idempotente + Silver confia. Misturar quebra rastreabilidade e audit trail. Não existe "meio-termo".

---

## 📅 14/07/2026 - Governança de Dados: DDL Explícito

### Contexto
`saveAsTable()` com inferência automática não garante controle sobre governança. Separar infraestrutura (DDL) de transformações (DML) torna o schema explícito e auditável.

### Decisão
* **Pasta `04_apoio/`** para scripts de infraestrutura → Separa DDL (estruturas) de notebooks (transformações)
* **DDL explícito** (`00_ddl_create_tables.sql`) → Define schemas, tipos e particionamento antes da carga
* **Metadados** (`099_ddl_table_comments.py`) → COMMENT ON TABLE/COLUMN no catálogo (data discovery)
* **INSERT ao invés de saveAsTable** → Tabelas já existem, apenas populamos dados

### Implementado
* Pasta `04_apoio/` com 2 arquivos SQL (criação + documentação)
* DDL: 3 schemas + 2 tabelas (bronze 14 cols, silver 18 cols) + comentários
* Notebooks 101 e 201: `createOrReplaceTempView()` + `INSERT OVERWRITE TABLE`
* README atualizado com nova estrutura

### Key Insight
O schema fica declarado e auditável antes da primeira carga, em vez de inferido pelo Spark a cada execução.

---

## 📅 14/07/2026 - Refatoração DRY: Nomenclatura de DataFrames

### Contexto
Notebook 201 violava princípio DRY com prefixos redundantes (`df_dre_bronze`, `df_dre_tipos_padronizados`). Nome do notebook já comunica camada e domínio.

### Decisão
* **Remover prefixos redundantes** → `df → df_padronizado → df_sem_duplicados → df_limpo → df_final`
* Nomenclatura descreve **transformação/estado**, não contexto já estabelecido pelo nome do notebook
* Comentários simplificados (de 4-5 linhas para 2 linhas por célula)

### Implementado
* Refatoradas 9 células do notebook 201
* Aplicado princípio DRY em todos DataFrames
* Comentários reduzidos mantendo clareza técnica

### Key Insight
DRY não é só código - aplica-se a nomenclatura e semântica. Nomenclatura autocontida ≠ nomenclatura redundante.

---

## 📅 14/07/2026 - Processamento Incremental: DELETE + APPEND (Bronze)

### Contexto
INSERT OVERWRITE deleta TODO o histórico a cada execução, inclusive anos anteriores. Ineficiente e arriscado para produção.

### Decisão
* **Bronze**: `DELETE WHERE ANO_REFER = X` + `APPEND` → Preserva histórico, reprocessa só o ano
* **Coluna ANO_REFER** extraída de DT_REFER → Usada para particionamento físico
* **Particionamento** `PARTITIONED BY (ANO_REFER)` → DELETE eficiente (só processa partição específica)
* Fonte CVM fornece ZIPs por ano → Alinhamento natural com estratégia incremental

### Implementado
* DDL: Adicionada coluna `ANO_REFER INT` + `PARTITIONED BY (ANO_REFER)` na bronze
* Notebook 101: `withColumn("ANO_REFER", year(...))` + DELETE condicional + append
* Silver também particionada por ANO (já tinha a coluna)

### Key Insight
Bronze usa DELETE+APPEND para snapshots completos por período. Se fonte fornece dados por partições naturais (ano/mês/dia), DELETE+APPEND é mais simples que MERGE e igualmente eficiente.

---

## 📅 14/07/2026 - MERGE Incremental (Silver)

### Contexto
Silver precisa capturar correções da fonte (CVM pode republicar DFPs corrigidos). DELETE+APPEND deleta toda partição; MERGE atualiza seletivamente.

### Decisão
* **MERGE com chave natural** `CNPJ_CIA + DT_REFER + CD_CONTA + ANO` → Atualiza existentes + insere novos
* **Incluir ANO no ON** → Otimiza MERGE (só processa partição específica)
* `UPDATE SET *` e `INSERT *` → Simplicidade (schema já validado no DDL)

### Implementado
* Notebook 201: Substituído INSERT OVERWRITE por MERGE INTO
* Chave composta identifica unicamente cada linha contábil da DRE
* Operação atômica (UPDATE + INSERT em uma transação)

### Key Insight
Escolha consciente por camada: Bronze snapshot (DELETE+APPEND), Silver transformado (MERGE). MERGE não é "sempre melhor" - cada padrão tem seu caso de uso ideal.

---

## 📅 22/07/2026 - Landing Zone e Preservação de Arquivos Originais

### Contexto
Bronze depende de fonte externa (CVM) estar sempre disponível para reprocessamentos. APIs instabilidades ou indisponibilidade impedem reconstruir pipeline. Compliance pode exigir arquivo original preservado.

### Decisão
* **Landing Zone em UC Volume** → `/Volumes/main/proj_cvm/landing/dfp/` preserva ZIPs originais
* **Metadados HTTP** → Arquivo `_metadata.json` por ano (Last-Modified, URL, tamanho)
* **Versionamento de arquivos** → Se CVM atualiza arquivo histórico, nova versão preservada (`.v<timestamp>`)
* **Bronze lê de Landing** → Não mais download direto da URL

### Implementado
* Notebook `003_download_cvm_para_landing.py` → Download + metadados + versionamento
* Estrutura: `/landing/dfp/2020/arquivo.zip` + `_metadata.json`
* Bronze ajustado para ler de Volume ao invés de URL
* Detecção automática de arquivos atualizados (compara Last-Modified)

### Key Insight
Landing Zone duplica storage mas elimina dependência de fonte externa em reprocessamentos. Crítico para ambientes regulatórios onde arquivo original é evidência.

---

## 📅 22/07/2026 - Versionamento em Bronze: Append-Only com Metadados

### Contexto
CVM pode republicar DFPs corrigidos anos depois. DELETE WHERE destrói auditoria ("quando a fonte corrigiu?"). Bronze precisa preservar histórico completo de ingestões.

### Decisão
* **Append-only em Bronze** → Nunca DELETE, sempre APPEND
* **Colunas de metadados**: `_versao_ingestao` (int crescente), `_last_modified_cvm` (timestamp fonte)
* **Silver filtra versão mais recente** → Window Function `row_number().over(Window.partitionBy("ano").orderBy(col("_versao_ingestao").desc())) == 1`
* **Tabela de controle** → `000_controle_ingestao` rastreia cada execução

### Implementado
* Bronze: colunas `_versao_ingestao`, `_last_modified_cvm`, `_ingest_ts` + APPEND
* Silver: Window Function filtra apenas versão mais recente por período
* Tabela `proj_cvm_01_bronze.000_controle_ingestao` (fonte, ano, URL, status)
* Notebook `002_ddl_controle_ingestao.py` cria estrutura de controle

### Key Insight
Append-only em Bronze é mais simples que MERGE e preserva auditoria completa. Silver resolve conflito de versões via query (filtro), não via DELETE. Permite comparar "versão publicada em 2020" vs "versão corrigida em 2024".

---

## 📅 22/07/2026 - Orquestrador Pipeline: Detecção Inteligente de Períodos

### Contexto
Pipeline processa anos fixos (hardcoded). Não detecta novos anos da CVM nem arquivos atualizados. Requer intervenção manual para adicionar anos.

### Decisão
* **Orquestrador (pre-flight check)** → Notebook `000_orquestrador_pipeline.py` define `ANOS_PROCESSAR` dinamicamente
* **Detecção automática**:
  - Consulta tabela de controle (o que já foi processado?)
  - Verifica metadados HTTP de cada ano (Last-Modified)
  - Compara: arquivo CVM mais recente que última ingestão?
* **Override manual** → Widget permite forçar anos específicos
* **Exporta variável** → `ANOS_PROCESSAR` disponível via `%run ./config_parametros`

### Implementado
* Notebook `000_orquestrador_pipeline.py` com lógica de detecção
* Função `get_anos_para_processar_inteligente()` em `config_parametros.py`
* Widget `anos_override` para forçar reprocessamento
* Notebooks downstream importam `ANOS_PROCESSAR` via `%run`

### Key Insight
Orquestrador é pre-flight check que elimina intervenção manual. Pipeline "acorda" sozinho quando CVM publica novo ano ou corrige arquivo histórico.

---

## 📅 22/07/2026 - Estratégias de Gravação por Cenário

### Contexto
Cada camada tem padrão de atualização diferente. Bronze append-only, Silver/Gold por período. DELETE+APPEND vs MERGE vs replaceWhere — qual usar?

### Decisão
* **Bronze**: Sempre APPEND (preserva histórico)
* **Silver/Gold batch periódico**: DELETE WHERE + APPEND (simples, idempotente)
* **Silver/Gold streaming**: MERGE (CDC, atualizações por registro)
* **replaceWhere**: Quando quer atomicidade (partição substituida em transação única)

### Implementado
* Bronze: `mode("append")` sempre
* Silver DRE: `DELETE FROM ... WHERE ano IN (...)` + `mode("append")`
* Documentado critérios de escolha por cenário
* Evita antipadrão: APPEND sem dedupe em Silver/Gold

### Key Insight
Não existe "estratégia sempre melhor". DELETE+APPEND é mais simples que MERGE para batch periódico. MERGE é essencial para streaming/CDC. Escolha consciente por camada reflete entendimento dos tradeoffs de cada estratégia.

---

## 04/10/2026 - Refatoração da Observabilidade: Fase 0 (jobs_metadata)

### Contexto
Implementação da Fase 0 da refatoração de observabilidade. O documento de design (`refatoracao_observabilidade.md`) propunha `jobs_metadata` como "tabela compartilhada, schema `proj_cvm_05_apoio`" (sem prefixo de ambiente). Isso quebra a convenção de `ambientes.json` onde `prod` tem `prefixo: proj_cvm` sem sufixo, mas dev/test têm sufixo. `jobs_metadata` deve seguir `{SCHEMA_APOIO}` por-ambiente, como todas as tabelas de apoio.

### Decisão
* **`jobs_metadata` por-ambiente em `{SCHEMA_APOIO}`** -> Segue a convenção do projeto: todas as tabelas de apoio usam a variável `SCHEMA_APOIO` resolvida por `ambientes.json`. O DDL usa `CREATE TABLE IF NOT EXISTS {SCHEMA_APOIO}.jobs_metadata`, idempotente. Cada ambiente filtra `system.lakeflow.jobs` por `tags['ambiente'] = AMBIENTE`, populando apenas os jobs daquele ambiente.

### Implementado
* Correção do `refatoracao_observabilidade.md`: "schema `proj_cvm_05_apoio`" corrigido para `{SCHEMA_APOIO}` por-ambiente
* DDL de `jobs_metadata` adicionado ao notebook `001_ddl_create_tables.py` (5 colunas: `job_id`, `job_name`, `ambiente`, `ativo`, `atualizado_em`)
* MERGE idempotente de populacao adicionado ao mesmo notebook: lê `system.lakeflow.job_run_timeline` pós-29/09, filtra por `tags['ambiente] = AMBIENTE`
* Documentacao atualizada: `README.md`, `arquitetura.md`, `estado_atual.md`, `evolucao_projeto.md`

### Key Insight
`system.lakeflow.jobs` tem coluna `tags` (map) com a chave `ambiente` preenchida para todos os jobs CVM ativos. Isso elimina a necessidade de manter um mapeamento manual `job_id -> ambiente` — o filtro `tags['ambiente'] = AMBIENTE` resolve naturalmente qual ambiente cada job pertence, sem infra adicional.

---

## 29/11/2026 - Expansão para DVA: Bronze 105 e EDA_005

### Contexto
Expansão do pipeline para a quinta demonstração do ZIP anual da CVM: DVA (Demonstração do Valor Adicionado), arquivo `dfp_cia_aberta_DVA_con_{ANO}.csv`. Protocolo do projeto: ingestão bronze, EDA entre bronze e silver, depois implementação da silver.

### Decisão
* Bronze 105 espelha 101-103 (mesma estrutura, guardrails e metadados), sem peculiaridades como a união MD+MI da DFC
* EDA_005 (205.813 registros, 539 empresas, 2021-2026) fechou as decisões da silver 205:
  * Dedup: reutilizar `deduplicar_por_versao` — as duplicatas da fonte são cópias exatas em massa (2.330 excedentes em 23 CNPJs; na DRE chegam a 1.058.361 em 525 CNPJs) e o tratamento "Bronze preserva, Silver colapsa" resolve 97% do volume
  * Exceção marginal: 32 chaves com valores divergentes dentro da mesma versão (padrão: duas cópias com o valor real e uma zerada) — a silver deve sinalizar, não bloquear; o mesmo padrão existe na DRE (18 chaves)
  * `derivar_hierarquia_conta` funciona sem adaptação — a DVA tem níveis 2 a 5, sem raiz de nível 1
  * Cast de `VL_CONTA` direto (a DVA não usa vírgula decimal); `DS_CONTA` mantida como texto livre da empresa

### Implementado
* Notebook `105_cvm_dfp_dva` (criado em git folder via CLI workspace import SOURCE), DDL da bronze 105 em `001_ddl_create_tables`, `COLUNAS_ESSENCIAIS_DVA` e fonte `dva` em `config_parametros`, `ambientes.json` atualizado, testes com 9 fontes mockadas
* Bronze 105 executada manualmente em dev: 2021-2026, 205.813 registros, sem falhas nem guardrails disparados
* `EDA_005_analise_dva_bronze` criado e executado em `04_exploracao/`
* DDL da silver `205_dva_dfp` adicionada ao `001_ddl_create_tables`
* Notebook `205_cvm_dfp_dva` criado (espelho do 201, sem `TIPO_ESTRUTURAL`, com guardrail novo `duplicatas_divergentes_intra_versao` em WARN) e executado em dev: 203.345 registros em 2021-2026 — exatamente as chaves únicas previstas no EDA_005; o guardrail disparou em 32 chaves (4 em 2023, 28 em 2025), sem bloquear
* Correção da detecção de anos: `dva_silver` estava ausente em `FONTE_TABELA_DESTINO` e `fontes_config` (décima fonte da detecção) — a primeira execução da silver rodou só o fallback [2026]; corrigida, processou 2021-2025 e pulou 2026 por idempotência

### Key Insight
As duplicatas da fonte CVM não são erro: o CSV é um relatório extraído de sistema que repete linhas em cópias exatas por quebras de seção. O tratamento do projeto resolve o volume; a minoria divergente (uma cópia com valor zerado) só precisa de sinalização, não de bloqueio.

---

## 30/11/2026 - Correção Retroativa do Desempate VERSAO nas Silvers 201-205

### Contexto
A EDA_006 descobriu que a coluna `VERSAO` da CVM (retificações acumuladas no próprio arquivo, sincronizadas por pacote) tem múltiplos valores por ano em todas as 6 bronzes, e que as silvers 201-205 deduplicam apenas por `_versao_ingestao` — entre submissões CVM do mesmo ingest, a escolha da VERSAO era arbitrária. A silver 206 (DRA) já nasceu com o desempate em cascata `_versao_ingestao DESC, VERSAO DESC` (decisão EDA_006, opção 2). Antes de estender a correção às 5 silvers antigas, o EDA transversal `EDA_versao_retificacoes_silvers` (04_exploracao, sem numeral — o numeral mapeia 1:1 um demonstrativo/bronze) quantificou o impacto real por silver e ano.

### Decisão
* Estender o desempate em cascata às silvers 201-205, alinhando as 6 silvers ao padrão da 206
* Evidência do EDA transversal (executado 30/11/2026, ambiente dev): 431 chaves corrigíveis, todas em 2021 (BPP 214, BPA 130, DVA 80, DFC 7, DRE 0); zero casos-borda (a VERSAO máxima sempre existe no último ingest — o filtro prévio MAX, opção 1 da EDA_006, ficou descartado); zero divergência de valor (a retificação da INTER & CO em 2021, versão 1→2, reemitiu os mesmos valores) — o impacto é de metadado (coluna VERSAO), nenhum valor publicado estava errado
* Guardrail de divergência intra-submissão: mantém o estado atual por fonte (205 WARN em 32 chaves reais, 206 FAIL); a extensão às 201-204 fica como pendência separada, condicionada ao levantamento por bronze
* Reprocessamento: apenas o ano de 2021 nas 5 silvers (o REPLACE WHERE cobre o ano atomicamente)

### Implementado
* Célula de dedup nas 5 silvers migrada de `coluna_versao="_versao_ingestao"` para `coluna_versao=["_versao_ingestao", col("VERSAO").cast(IntegerType())]`, com comentário citando a origem da decisão (201, 202, 203, 204 — com `METODO_DFC` na chave — e 205)
* `EDA_versao_retificacoes_silvers` criado e executado; células de achado e conclusões preenchidas
* Pendente: reprocessar 2021 nas 5 silvers e reexecutar o EDA para validar chaves_corrigiveis = 0

### Key Insight
Fotografia do dado não é lei da fonte, e medir antes de mudar separa urgência real de consistência: o EDA quantificou o impacto ANTES da migração e o resultado (zero valor divergente) reclassificou a correção de possível erro de valor publicado para correção de metadado — o que muda a ordem de prioridade, mas não a necessidade de consistência entre as 6 silvers.

