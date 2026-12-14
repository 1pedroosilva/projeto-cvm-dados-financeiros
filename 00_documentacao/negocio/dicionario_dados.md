# Dicionário de Dados - Projeto CVM Dados Financeiros

## Contexto de Negócio

### O que é a CVM?

A **Comissão de Valores Mobiliários (CVM)** é uma autarquia federal brasileira vinculada ao Ministério da Economia, responsável por:
* Regulamentar e fiscalizar o mercado de capitais brasileiro
* Proteger investidores
* Garantir transparência nas informações corporativas
* Regular empresas de capital aberto (ações negociadas em bolsa)

### Demonstrações Financeiras Padronizadas (DFP)

As **DFP** são relatórios financeiros **obrigatórios** que todas as companhias abertas brasileiras devem apresentar anualmente à CVM, contendo:
* Balanço Patrimonial (BP)
* Demonstração do Resultado do Exercício (DRE)
* Demonstração dos Fluxos de Caixa (DFC)
* Demonstração das Mutações do Patrimônio Líquido (DMPL)
* Demonstração do Valor Adicionado (DVA)
* Notas explicativas

**Periodicidade**: Anual (relatório consolidado do exercício fiscal)

**Público**: Todos os dados são públicos e disponíveis no [Portal de Dados Abertos da CVM](https://dados.cvm.gov.br/)

## Demonstração do Resultado do Exercício (DRE)

### O que é a DRE?

A **DRE** é um relatório contábil que demonstra:
* **Receitas** geradas pela empresa no período
* **Custos e despesas** incorridos
* **Resultado líquido** (lucro ou prejuízo)

### DRE Consolidada vs. Individual

* **DRE Consolidada**: Inclui resultados da empresa controladora + todas as controladas (visão do grupo econômico)
* **DRE Individual**: Apenas os resultados da empresa controladora

**Neste projeto**: Trabalhamos apenas com **DRE Consolidada** para ter visão completa do grupo empresarial.

### Estrutura da DRE

A DRE segue uma estrutura hierárquica padronizada:

```
Receita de Venda de Bens e/ou Serviços
(-) Custo dos Bens e/ou Serviços Vendidos
= Resultado Bruto

(-) Despesas Operacionais
  (-) Despesas com Vendas
  (-) Despesas Gerais e Administrativas
  (+/-) Outras Receitas/Despesas Operacionais
= Resultado Antes do Resultado Financeiro e Tributos

(+/-) Resultado Financeiro
  (+) Receitas Financeiras
  (-) Despesas Financeiras
= Resultado Antes dos Tributos sobre Lucro

(-) Imposto de Renda e Contribuição Social sobre Lucro
= Resultado Líquido das Operações Continuadas

(+/-) Resultado Líquido de Operações Descontinuadas
= Resultado Líquido do Período
```

## Demonstração do Fluxo de Caixa (DFC)

### O que é a DFC?

A **DFC** demonstra a geração e a aplicação de caixa no exercício, estruturada em blocos:
* `6.01` — Atividades operacionais
* `6.02` — Atividades de investimento
* `6.03` — Atividades de financiamento
* `6.04` — Variação de caixa e equivalentes
* `6.05` — Saldo final de caixa e equivalentes

### Método Direto vs. Método Indireto

A CVM publica a DFC em **dois arquivos por ano**, e cada companhia reporta em apenas um dos métodos por exercício:
* `DFC_MD` (método direto) — minoritária das companhias
* `DFC_MI` (método indireto) — majoritária das companhias

Ambos são ingeridos numa única tabela Bronze (`104_dfc_dfp`); a origem de cada registro fica em `_source_file`. Na Silver, a coluna derivada `METODO_DFC` (de `GRUPO_DFP`) registra o método e integra a chave de unicidade. O EDA 004 (15/11/2026, dataset completo: 249.330 registros, 538 empresas, 2021-2026) confirmou o invariante de método único — zero violações — mas 12 empresas migram de método entre exercícios: o método é atributo do reporte, não da empresa.

### Regras de Agregação (validadas no EDA 004)

* **Blocos aditivos**: `6.01`, `6.02` e `6.03` — a soma dos filhos recompõe o pai (99,8-99,9% dos casos). `6.04` é conta folha
* **`6.05` é derivada, não aditiva**: fórmula `6.05 = 6.01 + 6.02 + 6.03 + 6.04`, válida em 99,7% dos períodos. Somar `6.05` junto dos demais blocos gera dupla contagem
* **`DS_CONTA` não é chave semântica**: 121 contas têm mais de uma descrição, e no nível analítico a descrição é essencialmente livre por empresa (ex.: `6.01.01.10` com 594 descrições em 3.701 registros). Joins e filtros sempre por `CD_CONTA`
* **Séries temporais**: fixar `ORDEM_EXERC` para comparações entre períodos

## Demonstração do Valor Adicionado (DVA)

### O que é a DVA?

A **DVA** demonstra a riqueza criada pela companhia no exercício (receitas menos insumos adquiridos de terceiros) e como foi distribuída: remuneração de pessoal, impostos, remuneração de capital de terceiros (juros) e de sócios (lucros/dividendos).

**Neste projeto**: só a DVA consolidada (`DVA_con`), com cobertura idêntica à DRE em todos os anos (EDA_005).

### Regras (validadas no EDA 005 — 205.813 registros, 539 empresas, 2021-2026)

* **Hierarquia sem raiz de nível 1**: contas de nível 2 a 5 (`7.01` já é o topo; ex.: `7.08.01.01` — Remuneração Direta). `CD_CONTA_PAI` é NULL no nível 2
* **`DS_CONTA` é texto livre**: até 157 descrições distintas para uma mesma conta entre empresas — joins e filtros sempre por `CD_CONTA`
* **Valores negativos são legítimos** (19% dos registros): deduções e valores distribuídos entram com sinal negativo
* **Duplicatas da fonte**: cópias exatas em massa (o padrão do projeto resolve); 32 chaves com cópias divergentes dentro da mesma versão (padrão: duas cópias com o valor real e uma zerada) — o guardrail `duplicatas_divergentes_intra_versao` da silver 205 sinaliza WARN, sem bloquear
* **Escala monetária mista**: 98% dos registros em `MIL` — a silver normaliza para reais

## Demonstração do Resultado Abrangente (DRA)

### O que é a DRA?

A **DRA** amplia o resultado do período com os **outros resultados abrangentes** — aqueles que não transitam pelo resultado (reavaliações de ativos, eficácia de hedge, conversão de demonstrações de investidas no exterior) — até chegar ao resultado abrangente total.

**Neste projeto**: só a DRA consolidada (`DRA_con`), com cobertura idêntica à DRE em todos os anos (cross-check EDA_006).

### Regras (validadas no EDA_006 — 34.272 registros, 539 empresas, 2021-2026)

* **Hierarquia sem raiz de nível 1**: contas de nível 2 a 4 (bloco `4.xx`) — derivação padrão funciona sem adaptação; `CD_CONTA_PAI` NULL no nível 2
* **Valores negativos legítimos**: 27,4% dos registros (deduções e ajustes abrangentes)
* **Duplicatas da fonte**: 283 chaves duplicadas, todas cópias exatas (zero divergentes) — o guardrail `duplicatas_divergentes_intra_versao` da silver 206 **PARA** se um dia vier diferente (fotografia do dado não é lei da fonte)
* **Escala monetária mista**: 98,5% em `MIL` — a silver normaliza para reais
* **Desempate de retificações**: a silver 206 é a primeira a desempatar por `VERSAO` da CVM (cascata com `_versao_ingestao`) — ver "Reapresentação" abaixo

## Demonstração das Mutações do Patrimônio Líquido (DMPL)

### O que é a DMPL?

A **DMPL** demonstra a evolução dos componentes do patrimônio líquido no exercício — capital social, reservas, lucros ou prejuízos acumulados e outros resultados abrangentes — do saldo inicial ao final, incluindo ajustes e distribuições.

**Neste projeto**: só a DMPL consolidada (`DMPL_con`), sétimo e último demonstrativo DFP em escopo. É a única fonte com a coluna extra `COLUNA_DF`.

### Regras (validadas no EDA_007 — 1.169.912 registros bronze, 2021-2026)

* **`COLUNA_DF` é o componente do patrimônio líquido, não um período**: 8 valores (ex.: Capital Social Integralizado, Reservas de Capital, Lucros ou Prejuízos Acumulados, Patrimônio Líquido Consolidado), cada um em 12,46% dos registros; nula em 0,32% — normalizada em `SEM COLUNA_DF` na silver
* **Chave de unicidade com 5 colunas** — `(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC, COLUNA_DF)`: a mesma conta aparece uma vez por componente, então a chave de 4 colunas é inviável
* **Plano de contas próprio `5.x`** (não o `2.x` da BPP): níveis 2-4, sem conta raiz de nível 1, 7 contas no nível 2 (`5.01`-`5.07`); a derivação hierárquica padrão funciona sem adaptação
* **Duplicatas da fonte**: 11.388 chaves duplicadas — 11.287 com cópias exatas + 101 com cópias divergentes intra-submissão (padrão valor real + cópias zeradas, como na DVA) — guardrail `duplicatas_divergentes_intra_versao` em WARN
* **VERSAO**: padrão sistêmico 5/5/5/4/3/1 em 2021-2026, como nas demais fontes

## Estrutura dos Dados Fonte (CVM)

### Formato de Entrega

* **Formato**: Arquivo ZIP contendo múltiplos CSVs
* **URL**: `https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/dfp_cia_aberta_{ANO}.zip`
* **Arquivo DRE Consolidada**: `dfp_cia_aberta_DRE_con_{ANO}.csv`
* **Arquivos DFC Consolidada**: `dfp_cia_aberta_DFC_MD_con_{ANO}.csv` e `dfp_cia_aberta_DFC_MI_con_{ANO}.csv`
* **Arquivo DVA Consolidada**: `dfp_cia_aberta_DVA_con_{ANO}.csv`
* **Arquivo DRA Consolidada**: `dfp_cia_aberta_DRA_con_{ANO}.csv`
* **Arquivo DMPL Consolidada**: `dfp_cia_aberta_DMPL_con_{ANO}.csv`
* **Encoding**: ISO-8859-1 (Latin-1)
* **Separador**: `;` (ponto e vírgula)

### Colunas Principais (CSV Original)

**Identificadores**:
* `CNPJ_CIA`: CNPJ da companhia (cadastro nacional de pessoa jurídica)
* `DENOM_CIA`: Nome/denominação social da companhia
* `CD_CVM`: Código de identificação da companhia na CVM

**Período**:
* `DT_REFER`: Data de referência do documento (formato: YYYY-MM-DD)
* `DT_INI_EXERC`: Data de início do exercício fiscal
* `DT_FIM_EXERC`: Data de fim do exercício fiscal

**Conta Contábil**:
* `CD_CONTA`: Código da conta contábil (estrutura hierárquica)
* `DS_CONTA`: Descrição da conta contábil
* `ORDEM_EXERC`: Ordem de exercício (Último = exercício mais recente, Penúltimo = exercício anterior)

**Valores**:
* `VL_CONTA`: Valor da conta contábil (em unidade monetária)
* `ST_CONTA_FIXA`: Indica se a conta é fixa na estrutura da DRE

**Metadados**:
* `VERSAO`: Número da submissão do documento (1 = original; 2+ = retificações acumuladas no próprio arquivo). Padrão sistêmico das 7 fontes DFP, sincronizado por pacote: até 5 submissões por empresa/ano (5/5/5/4/3/1 em 2021-2026 — EDA_006, confirmado na DMPL no EDA_007)
* `GRUPO_DFP`: Tipo de demonstração (DF Consolidada - Demonstração do Resultado)
* `MOEDA`: Moeda dos valores (geralmente REAL)
* `ESCALA_MOEDA`: Escala monetária (MIL = milhares de reais, UNIDADE = reais)

> **Chave de unicidade da Silver**: A Silver deduplica por **4 colunas** — `(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC)`; **5 na DFC** (`+ METODO_DFC`) e **na DMPL** (`+ COLUNA_DF`, nula normalizada em `SEM COLUNA_DF`) — e não por todas as colunas listadas acima. `VERSAO` é colapsada pela Window Function (mantém apenas a versão mais recente); `GRUPO_DFP` é garantida pela separação de tabelas (uma tabela Bronze por tipo de demonstração). Detalhes técnicos em [`guardrails.md`](../tecnica/guardrails.md).

## Conceitos de Negócio

### Companhia Aberta

Empresa cujas ações são negociadas publicamente em bolsa de valores (B3 - Brasil, Bolsa, Balcão).

**Obrigações**:
* Prestar contas à CVM regularmente
* Publicar demonstrações financeiras padronizadas
* Manter transparência com investidores

### Exercício Fiscal

Período de 12 meses usado para fins contábeis e fiscais. No Brasil:
* Geralmente coincide com o ano civil (01/01 a 31/12)
* Algumas empresas podem ter exercício diferente (ex: julho a junho)

### Consolidação

Processo de combinar demonstrações financeiras de:
* **Controladora**: Empresa mãe
* **Controladas**: Empresas subsidiárias (mais de 50% de participação)

**Objetivo**: Mostrar o grupo econômico como uma única entidade.

### Reapresentação

Empresas podem **reapresentar** demonstrações financeiras corrigidas quando:
* Identificam erros
* Mudanças em normas contábeis
* Reclassificações

**Campo VERSAO**: Numera as submissões (1 = original, 2+ = retificações). Duas camadas de versionamento coexistem no pipeline: `_versao_ingestao` (interna — reingestões do pacote) e `VERSAO` (CVM — retificações da empresa). Todas as silvers desempatam em cascata (`_versao_ingestao DESC, VERSAO DESC`): entre original e retificado, sobrevive o **retificado**. A cascata nasceu na 206 (EDA_006), foi migrada para as 201-205 em 30/11/2026 e aplicada por construção na 207.

## Hierarquia de Contas

### Estrutura de Código de Conta

O campo `CD_CONTA` segue uma estrutura hierárquica:

* **Nível 1**: `1` = Conta principal
* **Nível 2**: `1.01` = Subconta
* **Nível 3**: `1.01.01` = Subconta de subconta
* **Nível 4**: `1.01.01.01` = Detalhamento maior

**Exemplo**:
```
3       - Resultado Antes dos Tributos sobre Lucro
3.05    - Tributos sobre Lucro
3.05.01 - Imposto de Renda e Contribuição Social sobre Lucro
3.06    - Resultado Líquido das Operações Continuadas
```

### Contas Fixas vs. Variáveis

* **Contas Fixas** (`ST_CONTA_FIXA = S`): Estrutura obrigatória da DRE, presente em todas as empresas
* **Contas Variáveis** (`ST_CONTA_FIXA = N`): Detalhamentos específicos de cada empresa

### Colunas Derivadas na Silver

A camada Silver enriquece os dados com 4 colunas derivadas da estrutura hierárquica de `CD_CONTA`:

| Coluna | Tipo | Origem | Descrição |
| --- | --- | --- | --- |
| `ST_CONTA_FIXA` | STRING | Bronze (projetada) | S = conta fixa da estrutura CVM, N = detalhamento específico por empresa |
| `NIVEL_CONTA` | INT | Derivado de `CD_CONTA` | Nível hierárquico (1 a 5), calculado via `size(split(CD_CONTA, "[.]"))` |
| `CD_CONTA_PAI` | STRING | Derivado de `CD_CONTA` | Conta pai na hierarquia — tudo antes do último `.` (NULL para nível 1) |
| `CD_CONTA_RAIZ` | STRING | Derivado de `CD_CONTA` | Conta raiz — primeiro segmento antes do primeiro `.` (ex: `3.01.01` → `3`) |

**Double-counting**: Somar todos os registros de uma empresa soma pais + filhos, inflando o total. Dashboards e análises devem filtrar por `NIVEL_CONTA` para agregar apenas contas do mesmo nível.

## Regras de Negócio

### Dados Consolidados

* Sempre trabalhar com **DRE Consolidada** (`dfp_cia_aberta_DRE_con_{ANO}.csv`)
* Não misturar com DRE individual para evitar dupla contagem

### Versão Mais Recente

* Uma empresa pode ter múltiplas versões do mesmo documento
* **Regra**: Sempre usar a **última versão** (MAX(VERSAO) por empresa/período)
* **Implementação Silver**: A Window Function `PARTITION BY` pela chave de negócio da fonte, `ORDER BY _versao_ingestao DESC, VERSAO DESC`, seleciona `row_number() == 1`. `VERSAO` não participa da chave de unicidade — é consumida pelo ordenamento. Ver [`guardrails.md`](../tecnica/guardrails.md).

### Chave de Unicidade da Silver

A chave de negócio da Silver é composta por **4 colunas** — **5 na DFC** (acrescenta `METODO_DFC`) e **na DMPL** (acrescenta `COLUNA_DF`, nula normalizada em `SEM COLUNA_DF` antes da dedup):

```
(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC)               — DRE, BPA, BPP, DVA, DRA
(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC, METODO_DFC)   — DFC
(CNPJ_CIA, DT_REFER, CD_CONTA, ORDEM_EXERC, COLUNA_DF)   — DMPL
```

`VERSAO` e `GRUPO_DFP` — listadas acima como colunas principais da fonte CVM — **não participam da deduplicação** na Silver:

* **VERSAO**: a Silver seleciona apenas a versão mais recente via Window Function (`ORDER BY _versao_ingestao DESC, row_number() == 1`). Incluir `VERSAO` na chave manteria múltiplas versões do mesmo registro.
* **GRUPO_DFP**: cada notebook Silver processa um tipo de demonstração a partir de uma tabela Bronze dedicada (DRE -> `101_dre_dfp`, BPA -> `102_bpa_dfp`, BPP -> `103_bpp_dfp`, DFC -> `104_dfc_dfp`). A separação por grupo é garantida pela divisão de tabelas.

> **Detalhes técnicos**: ver [guardrails.md](../tecnica/guardrails.md) — seção "Chave de Unicidade da Silver".

### Comparação Temporal

* Campo `ORDEM_EXERC`:
  - `Último` = Exercício corrente (ano sendo reportado)
  - `Penúltimo` = Exercício anterior (para comparação YoY)

### Valores Monetários

* **Atenção**: Verificar campo `ESCALA_MOEDA`
* Se `ESCALA_MOEDA = MIL`, multiplicar `VL_CONTA` por 1.000 para obter valor real
* Se `ESCALA_MOEDA = UNIDADE`, usar `VL_CONTA` diretamente

## Casos de Uso

### Análise de Rentabilidade

* **Margem Bruta**: (Resultado Bruto / Receita Líquida) × 100
* **Margem Líquida**: (Resultado Líquido / Receita Líquida) × 100
* **EBITDA**: Resultado antes de juros, impostos, depreciação e amortização

### Comparação Setorial

* Comparar métricas entre empresas do mesmo setor
* Identificar outliers (empresas com performance excepcional ou ruim)
* Benchmarking setorial

### Análise Temporal

* Evolução de receitas ao longo dos anos
* Crescimento de lucro líquido
* Identificação de tendências (crescimento/queda sustentada)

## Referências

* **Portal de Dados Abertos CVM**: https://dados.cvm.gov.br/
* **Manual de Dados Abertos CVM**: https://dados.cvm.gov.br/documents/
* **Lei das S.A. (Lei 6.404/76)**: Base legal para demonstrações financeiras
* **Normas CPC**: Comitê de Pronunciamentos Contábeis (padrões contábeis brasileiros)

## Glossário

* **CVM**: Comissão de Valores Mobiliários
* **DFP**: Demonstrações Financeiras Padronizadas
* **DRE**: Demonstração do Resultado do Exercício
* **DMPL**: Demonstração das Mutações do Patrimônio Líquido
* **DFC**: Demonstração dos Fluxos de Caixa
* **DVA**: Demonstração do Valor Adicionado
* **DRA**: Demonstração do Resultado Abrangente
* **BPA**: Balanço Patrimonial Ativo
* **BPP**: Balanço Patrimonial Passivo
* **CNPJ**: Cadastro Nacional da Pessoa Jurídica
* **CIA**: Companhia (empresa)
* **B3**: Brasil, Bolsa, Balcão (bolsa de valores brasileira)
* **EBITDA**: Earnings Before Interest, Taxes, Depreciation and Amortization
* **YoY**: Year over Year (comparação ano sobre ano)