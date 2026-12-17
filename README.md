<p align="center">
  <img src="https://img.shields.io/badge/python-3.9%2B-blue?logo=python&logoColor=white" alt="Python 3.9+" />
  <img src="https://img.shields.io/badge/DuckDB-powered-FFF000?logo=duckdb&logoColor=black" alt="DuckDB" />
  <img src="https://img.shields.io/badge/Splink-4.x-orange" alt="Splink 4.x" />
  <img src="https://img.shields.io/badge/dados-LGPD%20sens%C3%ADveis-critical" alt="Dados sensíveis LGPD" />
  <a href="https://doi.org/10.5281/zenodo.22098376"><img src="https://zenodo.org/badge/1334423553.svg" alt="DOI"></a
</p>

<h1 align="center">Sistema de Deduplicação Probabilística de Registros de Saúde</h1>

<p align="center">
  <b>Record linkage</b> em larga escala para bases de saúde brasileiras (DATASUS · SINAN · SIM · SINASC · CadÚnico)<br/>
  usando <b>DuckDB</b> + <b>Splink</b> (Expectation-Maximization) + um motor de regras de refinamento desenvolvido em cima de casos reais.
</p>

<p align="center">
  <sub>Autores: Dayan Carvalho Ramos Salles de Oliveira, Alexandre Vilhena da Silva Neto, Mário Cesar Ferreira Lima Junior, Julia Stefanie Santos Mendonça, Fabiana Godoy Malaspina, Camila Arantes Ferreira Brecht D'oliveira </sub>
</p>

---

## Introdução

Bases de saúde pública brasileiras: SINAN, SIM, SINASC, CadÚnico, e os sistemas estaduais/municipais que se alimentam delas, quase nunca compartilham um identificador único de pessoa. O mesmo indivíduo pode aparecer dezenas de vezes ao longo dos anos, em bases diferentes, com o nome grafado de formas ligeiramente distintas, datas de nascimento digitadas com erro, campos de mãe/pai preenchidos ou não, e às vezes só uma idade aproximada em vez de uma data exata. Sem uma forma confiável de dizer "estes três registros são a mesma pessoa", qualquer análise longitudinal (série histórica de um paciente, contagem real de óbitos, cruzamento entre programas sociais e de saúde) fica sujeita a subcontagem ou duplicidade.

Este repositório contém um pipeline único em Python que resolve esse problema fim a fim: ele lê as bases originais em praticamente qualquer formato usado pelo DATASUS, padroniza os campos-chave, roda uma deduplicação probabilística com o [Splink](https://moj-analytical-services.github.io/splink/) (que aprende, via Expectation-Maximization, o quanto cada semelhança de campo pesa a favor de "é a mesma pessoa"), e então passa cada par candidato por um **motor de regras de refinamento** construído a partir de revisão manual de milhares de casos reais, porque em dados de saúde brasileiros, nome de mãe ausente, sobrenome trocado por erro de digitação e abreviações de primeiro nome são a regra, não a exceção. No final, cada indivíduo real recebe um identificador único (`id_global`) que amarra todos os seus registros, em todas as bases, ao longo do tempo.

O pipeline foi desenhado para rodar sem servidor externo (tudo em DuckDB, local), ser **retomável** após interrupções, processar bases maiores que a RAM disponível (via *spillover* para disco e processamento em blocos por ano), e permitir **auditoria e correção manual** das decisões antes da consolidação final.

> **Este projeto lida com dados pessoais sensíveis de saúde (nome, filiação, data de nascimento) sujeitos à LGPD.** 


## Sumário

- [Visão geral do fluxo](#visão-geral-do-fluxo)
- [Requisitos e instalação](#requisitos-e-instalação)
- [Como usar](#como-usar)
- [Configuração (`UserConfig`)](#configuração-userconfig)
- [Bases com tratamento especial](#bases-com-tratamento-especial)
- [Arquivos de saída](#arquivos-de-saída)
- [Retomada, cache e auditoria manual](#retomada-cache-e-auditoria-manual)
- [Log e monitoramento](#log-e-monitoramento)
- [Proteção de dados (LGPD)](#proteção-de-dados-lgpd)

---

## Visão geral do fluxo

```
 data_folder (CSV, TXT, DBF, DBC, Parquet, Excel)
            │
            ▼
 PART 1 ─ Leitura e unique_id ───────► complete_files_folder/<base>.parquet
            │
            ▼
 PART 2 ─ Padronização ──────────────► base_padronizada_pre_dedup.parquet (cache)
            │
            ▼
 PART 3 ─ Deduplicação por grupos de ano de nascimento
            ├─ Passada 1: registros com data de nascimento
            ├─ Passada 2: registros só com idade
            └─ Passada do CadÚnico (só com CADUNIC_BASE_FINAL = True)
                  │  Splink (predict) → filtros F1 → F2 → F3
                  ▼
         Union-Find + ligação por CPF → desambiguação (SIM, óbito, CPF)
            │
            ▼
 Bases finais ───────────────────────► final_matches*.parquet / final_todos*.parquet
            │
            ▼
 Relatório ──────────────────────────► resumo_geral_pareamento.csv / .html
```

### Part 1 — Leitura dos arquivos

Cada arquivo da pasta de entrada (só o nível de cima; subpastas são ignoradas) vira um Parquet com todas as colunas como **texto UTF-8** e uma coluna `unique_id` no formato `<base>_<n>`. Um arquivo que falha é registrado no log e não interrompe os demais.

- **Formatos:** `.csv`, `.txt`, `.dbf`, `.dbc`, `.parquet`, `.xlsx`, `.xls`. Cada aba de Excel vira uma base `<arquivo>_<aba>`. Arquivos com o mesmo nome e extensões diferentes recebem a extensão no nome da base.
- **Encoding:** o que já é UTF-8 fica como está; o restante é decodificado com `cp1252`, `cp850` ou `cp860`, escolhido pelo texto mais plausível em português numa amostra espalhada pelo arquivo (ou forçado em `encoding_forcado`). A dupla codificação (`GonÃ§alves`) é corrigida só onde o padrão aparece.
- **CSV/TXT:** delimitador detectado automaticamente (`;` `,` tab `|`). Linhas com aspas soltas, quebradas ou com delimitador sobrando no fim são recuperadas apenas se conferirem com o perfil das colunas; as demais são separadas.
- Antes de gravar, o script confere se há espaço em disco suficiente.

### Part 2 — Padronização

Monta a tabela `master_dedup` com as variáveis padronizadas:

- **Detecção de variáveis** pelas listas `possible_names_*` (busca sem diferenciar maiúsculas/minúsculas).
- **Nomes** (pessoa, mãe, pai): sem acentos e caracteres não alfabéticos, em minúsculas, sem os prefixos `senhor/senhora/sr/sra`. Viram `NULL` os nomes que:
  - estão em `termos_invalidos_exatos`;
  - contêm uma palavra de `termos_invalidos_regex`;
  - têm até `tamanho_minimo_nome` caracteres;
  - são uma única letra repetida (`aaaa`).
- **Primeiro nome** de pessoa, mãe e pai (`primeiro_nome_*_std`).
- **Data de nascimento:** detecção do formato e conversão para `DDMMYYYY`; anos fora de 1900–ano atual são corrigidos pelos dois últimos dígitos (ex.: `0993 → 1993`, `0018 → 2018`).
- **Sexo de blocagem (`sexo_blocking`):** o sexo majoritário do primeiro nome em todo o conjunto de dados (empate → `M`); registros sem sexo e sem maioria definida ficam com `M`.
- **CPF:** limpeza (inclusive notação científica e `.0` no fim), validação dos dígitos verificadores e criação do `cpf_match` (`cpfm_000001`, …), o mesmo código para o mesmo CPF em todas as bases.
- **Datas de evento:** `dtnotific_std` (da primeira coluna de `possible_names_data_notificacao` com preenchimento ≥ `minimo_preenchimento_dtnotific`, completada pelas demais) e `dtobito_std` (só nas bases SIM).
- **Bases sem data de nascimento (modo idade):** o ano de nascimento é estimado por *ano da notificação − idade*, e cada registro é **triplicado** (−1, 0 e +1 ano; sufixos `_tm1`, `_t0`, `_tp1`, com `origem_idade = 1`). Registros sem idade ou sem data de notificação são descartados, com aviso no log.

### Part 3 — Deduplicação

Os anos de nascimento são agrupados de acordo com a memória disponível (estimativa de pares por ano × sexo), e cada grupo é processado separadamente.

**Regra de blocagem** (um único `CustomRule` do Splink com *salting*):

- ano de nascimento e/ou `sexo_blocking` e/ou município, conforme `usar_blocagem_*`;
- similaridade de nome (Levenshtein normalizado) ≥ `threshold_nome`;
- sem pares SIM × SIM nem CadÚnico × CadÚnico;
- sem pares SINASC × SINASC no modo filho;
- sem pares em que os dois lados têm CPF válido;
- na passada 2, pelo menos um lado do par precisa ser um registro só com idade.

Cópias exatas dentro do mesmo `cpf_match` ficam fora do Splink e voltam ao grupo pelo CPF na consolidação.

**Passadas:**

| Passada | Registros carregados | Comparações no Splink | Corte de nome nos pares |
|---|---|---|---|
| 1 | Com data de nascimento (`origem_idade = 0`) | nome + data de nascimento | ≥ `threshold_nome` |
| 2 | Todos os registros dos anos que têm registros só com idade | apenas nome | ≥ 0,85 quando um lado é só idade |
| CadÚnico | Linhas do CadÚnico; procura par quem não tem CPF válido nem par com outra base | nome + data de nascimento | ≥ `threshold_nome` |

O Splink é usado com `link_type="dedupe_only"` e `linker.inference.predict()`; o script não tem etapa de treinamento do modelo (estimativa de parâmetros m/u). Cada par recebe `match_probability` e scores de 0 a 100 de nome, mãe, pai, data e primeiro nome.

**Decisão do par (`decisao_final`):**
- com `usar_decisao_refinada = True`, vale o resultado dos filtros F1 → F2 → F3;
- senão, com `usar_splink = True`, vale `splink_decision` (`match_probability ≥ threshold_match_probability_cluster`).

**Filtros de refinamento** (em SQL, dentro do DuckDB):

- **F1 — Nome × Data × Pais.** Aprova o par se mãe e pai **não** estiverem na faixa [15, 50) e se valer uma das condições:
  1. nome em [50, 85), mãe e pai ausentes ou < 15, data = 100;
  2. nome em [50, 85), mãe ou pai ≥ 50, data ≥ 85;
  3. nome ≥ 85 e data ≥ 85.
- **F2 — Primeiro nome.** Rejeita o par se o primeiro nome da pessoa, da mãe ou do pai ficar abaixo de um limiar que depende do tamanho do primeiro nome e da faixa do nome completo (A: < 85; B/C: ≥ 85). Há duas exceções:
  - o primeiro nome “grudado” com o segundo (`anapaula` × `ana`) passa no limiar;
  - a abreviação de uma letra (`j` × `jose`) é aceita quando o nome completo ≥ `threshold_nome_abreviacao`.
- **F3 — Sobrenomes.** Conta sobrenomes faltantes e trocados da pessoa, da mãe e do pai, com pareamento iterativo de tokens e de abreviações, e rejeita conforme as faixas e os limites `max_sobrenome_*`. Nome completo ≥ 95 (faixa C) não é rejeitado por sobrenome. O par é repescado quando o nome completo sem espaços tem similaridade ≥ `threshold_sobrenome_grudado_total`.
- Registros só com idade passam por **F1-ID** (as mesmas condições, sem a data), **F2-ID** e **F3-ID**.

Cada par guarda o motivo em `decision_reason` (ex.: `Aprovado F1`, `F2: primeiro nome pessoa abaixo do threshold`, `F3: sobrenome mae insuficiente`).

**Triplicatas do modo idade:** para cada registro original, fica só o par aprovado com maior score de nome; em caso de empate, vence a variante do ano exato (*ano da notificação − idade*).

### Consolidação e desambiguação

1. Os pares aprovados e os registros com o mesmo `cpf_match` são unidos por **Union-Find**. O representante de cada cluster é o menor `unique_id`, e o `id_global` (`cluster_0001`, …) é estável entre execuções.
2. No CadÚnico, uma linha sem CPF válido que pareou diretamente com uma linha de CPF válido herda o `cpf_match` dela.
3. Um `id_global` é dividido quando contém:
   - dois ou mais registros do **SIM**;
   - registro notificado **depois de um óbito** do grupo (por dia, ou por ano quando não há dia; mesmo dia não conta; sem data não bloqueia);
   - dois ou mais **CPFs diferentes**.

   Grupos sem CPF são divididos por âncoras (cada óbito do SIM e os registros posteriores a todos os óbitos). Grupos com CPF são remontados por uma cadeia de força: as ligações mais fortes entram primeiro, e os registros do mesmo CPF ficam sempre juntos; conflitos internos geram `warning_cpf`.
4. Registros que ficaram sozinhos deixam de contar como pareados, e cada um recebe um `id_global` próprio. No CadÚnico, só conta como pareada a ligação com outra base.

---

## Requisitos e instalação

- Python 3.9+
- Espaço em disco: o DuckDB transborda para `./temp_duckdb`, e cada base é copiada para `complete_files_folder`.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

| Pacote | Uso |
|---|---|
| `duckdb`, `splink` (v4), `pandas`, `polars`, `pyarrow`, `numpy`, `psutil` | Obrigatórios |
| `jinja2`, `matplotlib` | Relatório HTML (`DataFrame.style` com gradiente de cor) — necessários ao final da execução |
| `pyreaddbc` | Arquivos `.dbc` do DATASUS |
| `openpyxl` (`.xlsx`), `xlrd` (`.xls`) ou `python-calamine` | Arquivos Excel (`calamine` é usado automaticamente se instalado) |
| `ftfy` | Correção mais completa de dupla codificação (opcional) |

## Como usar

1. Coloque todas as bases em **uma única pasta**.
2. No script, ajuste os caminhos no início da classe `UserConfig`:

   ```python
   data_folder: str = "E:/SINAN_RN/BASES"                            # bases de entrada
   complete_files_folder: str = "E:/SINAN_RN/BASES/COMPLETE_WITH_ID" # bases originais + unique_id
   results_folder: str = "E:/SINAN_RN/BASES/DEDUP_RESULTS"           # resultados
   database_file: str = "E:/SINAN_RN/BASES/dedup_database.duckdb"    # banco DuckDB de trabalho
   ```

3. Revise os demais parâmetros e execute:

   ```bash
   python dedup_script_refinado_v3_splink_ultimo_08122026_tabulacao_final_com_duckdb_1.py
   ```

O script não recebe argumentos de linha de comando; tudo é configurado no `UserConfig`. O DuckDB usa `n_cpus − 2` threads e até 75% da RAM livre.

### Convenção de nomes de arquivo

O nome do arquivo define a fonte (`fonte`) dos registros:

| Contém no nome | Fonte | Comportamento |
|---|---|---|
| `SINASC` | `SINASC` | Mapeamento fixo de variáveis (modo mãe ou filho) |
| `CADUNICO` | `CADUNICO` | Não deduplica entre si (exceto na passada própria) |
| `SIM` | `SIM` | Âncora de óbito; não deduplica entre si |
| outro | nome da base | Base comum |

> ⚠️ A identificação do SIM é por substring (`"SIM" in nome`): evite nomes de arquivo que contenham “SIM” por acaso.

---

## Configuração (`UserConfig`)

### Similaridade e Splink

| Parâmetro | Padrão | Uso no script |
|---|---|---|
| `threshold_nome` | 0.50 | Similaridade mínima de nome (blocagem, comparação do Splink e corte dos pares) |
| `threshold_data_nascimento` | 0.85 | Nível de comparação da data de nascimento no Splink |
| `threshold_match_probability_predict` | 0.6 | Probabilidade mínima no `predict` (passadas 1 e CadÚnico) |
| `threshold_match_probability_cluster` | 0.02 | Corte de `splink_decision` (passadas 1 e CadÚnico) |
| `threshold_match_probability_predict_idade` | 0.01 | Probabilidade mínima no `predict` (passada 2) |
| `threshold_match_probability_cluster_idade` | 0.07 | Corte de `splink_decision` (passada 2) |
| `salting_partitions` | 16 | *Salting* da regra de blocagem |
| `usar_splink` | True | Usa `splink_decision` como decisão quando o refinamento está desligado |
| `usar_decisao_refinada` | True | Aplica os filtros F1 → F2 → F3 |

### Blocagem

| Parâmetro | Padrão |
|---|---|
| `usar_blocagem_ano` | True |
| `usar_blocagem_sexo` | True |
| `usar_blocagem_municipio` | False — se ativado, exige o mesmo município (ou município ausente em um dos lados) |

### Refinamento

| Parâmetro | Padrão | Descrição |
|---|---|---|
| `threshold_nome_faixa_b_min` / `threshold_nome_faixa_c_min` | 0.85 / 0.95 | Limites das faixas A (< 85), B (85–95) e C (≥ 95) |
| `threshold_primnome_faixa_a_tam3/5/8/max` | 75 / 70 / 67 / 65 | Limiar do primeiro nome na faixa A, por tamanho (≤ 3, ≤ 5, ≤ 8, > 8) |
| `threshold_primnome_faixa_bc_tam3/5/8/max` | 65 / 60 / 57 / 60 | Idem, faixas B e C |
| `threshold_nome_abreviacao` | 0.85 | Nome completo mínimo para aceitar primeiro nome abreviado |
| `max_sobrenome_faltante_pessoa` / `max_sobrenome_trocado_pessoa` | 1 / 0 | Tolerância de sobrenomes da pessoa (faixa B) |
| `max_sobrenome_faltante_pais` / `max_sobrenome_trocado_pais` | 2 / 1 | Tolerância de sobrenomes de mãe e pai |
| `threshold_sobrenome_grudado_total` | 85 | Repescagem pelo nome completo sem espaços |

### Leitura, nomes e datas

| Parâmetro | Descrição |
|---|---|
| `encoding_forcado` | Força o encoding de uma base, ex.: `{'SINAN_TB_2003': 'cp850'}` (chave: nome do arquivo sem extensão; Excel: `<arquivo>_<aba>`) |
| `pasta_temporaria_leitura` | Onde os DBC são descomprimidos (padrão: `_temp_leitura` dentro de `data_folder`) |
| `aplicar_limpeza_nomes` | Liga a limpeza de nomes |
| `tamanho_minimo_nome` | Nomes com até esse número de caracteres viram `NULL` (padrão 4) |
| `termos_invalidos_exatos` / `termos_invalidos_regex` | Termos que invalidam um nome |
| `minimo_preenchimento_dtnotific` | Preenchimento mínimo (0.95) para a coluna de notificação ser a principal |
| `possible_names_*` | Nomes de colunas aceitos para cada variável — **acrescente aqui as variações das suas bases** |

### Bases de referência na saída

| Parâmetro | Padrão | Efeito |
|---|---|---|
| `SIM_BASE_FINAL` | False | Com `False`, os registros do SIM **que não parearam** ficam fora de `final_todos` |
| `CADUNIC_BASE_FINAL` | False | Com `False`, idem para o CadÚnico; com `True`, também ativa a passada do CadÚnico |


---

## Bases com tratamento especial

**SINASC** — escolha exatamente um modo (os dois `True` ou os dois `False` interrompem a execução):

| Modo | `sinasc_mae` | `sinasc_filho` | Mapeamento |
|---|---|---|---|
| Mãe | True | False | `NOMEMAE` → nome, `DTNASCMAE` → data de nascimento, `CODMUNRES` → município, sexo = `F` |
| Filho | False | True | `NOMEMAE` → nome, `DTNASC` → data de nascimento, `NOMEPAI` → campo de apoio (como “mãe”), `CODMUNRES` → município; pares SINASC × SINASC bloqueados |

No SINASC, a `DTNASC` também é usada como data de evento.

**SIM** — cada registro é uma âncora de óbito (`DTOBITO`): dois SIM nunca ficam no mesmo indivíduo, e registros notificados depois do óbito são separados dele.

**CadÚnico** — com `CADUNIC_BASE_FINAL = True`, linhas sem CPF válido que não parearam com outra base nas passadas 1 e 2 procuram par dentro do próprio CadÚnico.

---

## Arquivos de saída

Em `results_folder`:

| Arquivo | Conteúdo |
|---|---|
| `base_padronizada_pre_dedup.parquet` | Base padronizada (cache das Parts 1 e 2) |
| `pares_auditoria.parquet` | Todos os pares que saíram do Splink e passaram no corte de nome: nomes padronizados, scores, `match_probability`, `decisao_refinada`, `decisao_final`, `decision_reason`, contagens de sobrenomes, `id_global_l/_r` e colunas da desambiguação |
| `pares_c_match.parquet` | Um registro original por linha, só dos pareados: `unique_id`, `id_global`, `fonte`, `SUB_PAR_SIM`, `motivo_divisao`, `cpf_match`, `warning_cpf` |
| `pares_todos.parquet` | Todos os registros das bases originais (após o filtro de `SIM_BASE_FINAL`/`CADUNIC_BASE_FINAL`): `unique_id`, `id_global`, `fonte`, `have_match`, `pareado`, `pareado_sim`, `SUB_PAR_SIM`, `motivo_divisao`, `cpf_match`, `warning_cpf` |
| `final_matches.parquet` (ou `final_matches_01.parquet`, …) | Dados **originais** dos registros pareados + colunas de controle |
| `final_todos.parquet` (ou `final_todos_01.parquet`, …) | Dados **originais** de todos os registros + colunas de controle |
| `resumo_geral_pareamento.csv` / `.html` | Resumo por par de fontes (A × B): total de registros, registros deduplicados, pares, pares verdadeiros (`decisao_final` = 1) e percentuais |
| `linhas_rejeitadas/<base>_linhas_rejeitadas.txt` / `<base>_linhas_recuperadas.txt` | Linhas de CSV/TXT separadas ou recuperadas na leitura (quando houver) |

As bases finais são divididas em vários arquivos quando o tamanho estimado passa de 75% da RAM livre. Em `complete_files_folder` fica cada base original convertida para Parquet, com `unique_id`.

Colunas de controle principais:
- `id_global`: identificador do indivíduo;
- `have_match`: registro pertence a um cluster com mais de um registro;
- `pareado`: registro ligado a outro (no CadÚnico, só conta ligação com outra base);
- `pareado_sim`: o indivíduo tem registro no SIM;
- `SUB_PAR_SIM` / `motivo_divisao`: resultado da desambiguação;
- `warning_cpf`: conflito dentro do bloco de um CPF.

---

## Retomada, cache e auditoria manual

- **Cache da padronização:** se `base_padronizada_pre_dedup.parquet` existir, as Parts 1 e 2 são puladas. Apague-o para reprocessar do zero.
- **Retomada:** bases já lidas e já padronizadas, anos já processados nas passadas 1 e 2 e anos da passada do CadÚnico ficam registrados no banco DuckDB (`database_file`). Uma execução interrompida continua de onde parou, usando o mesmo banco.
- **Complemento de datas:** se uma base padronizada antiga não tiver `dtnotific_std`/`dtobito_std`, o script as acrescenta a partir de `complete_files_folder`, sem refazer o Splink.
- **Auditoria manual:** edite `decisao_final` em `pares_auditoria.parquet` e apague `pares_c_match.parquet`, `pares_todos.parquet` e os `final_*.parquet`. Na próxima execução, o script sincroniza as decisões editadas e refaz só a consolidação, as bases finais e o relatório.

## Log e monitoramento

Cada execução grava a saída completa (stdout e stderr) em `log_deduplicacao_AAAAMMDD_HHMMSS.txt`, no diretório de execução. Na Part 3, linhas `[MONITOR]` registram, por grupo de anos, registros, pares gerados e aprovados, uso de RAM e tempo por etapa, com um resumo ao final de cada grupo.

---

## Proteção de dados (LGPD)

Este repositório contém **apenas código**. As bases processadas contêm dados pessoais e sensíveis de saúde e **não devem ser versionadas** — o `.gitignore` do repositório exclui Parquet, DuckDB, DBC, DBF, CSV, Excel, logs e as pastas temporárias. Antes de publicar, confira também se os caminhos em `UserConfig` não expõem informações internas.
