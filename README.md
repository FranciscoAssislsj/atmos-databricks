# 🌦️ ATMOS: pipeline de dados climáticos na Azure

![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)
![Azure Key Vault](https://img.shields.io/badge/Azure%20Key%20Vault-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)

O ATMOS é um pipeline de dados de ponta a ponta. Ele junta dados meteorológicos de duas fontes, o **INMET** (histórico medido por estações) e a API **Visual Crossing** (dados diários recentes), e entrega uma **série climática contínua por cidade** num dashboard.

Mostra, num caso real:

- **Ingestão orquestrada** no Azure Data Factory, com segredos no Key Vault e versionamento em Git.
- **Arquitetura medalhão** (bronze, silver e gold) no Azure Databricks com Unity Catalog e Delta Lake.
- **Ingestão incremental** com Auto Loader e **cargas idempotentes**.
- **Padronização entre fontes** num esquema canônico único.
- **Job agendado** com dependências entre tarefas e atualização automática do dashboard.

---

## 📋 Sumário

- [Arquitetura](#-arquitetura)
- [Fontes de dados](#-fontes-de-dados)
- [Estrutura do repositório](#-estrutura-do-repositório)
- [Ingestão: Azure Data Factory](#-ingestão-azure-data-factory)
- [Processamento: Azure Databricks](#-processamento-azure-databricks)
  - [Bronze](#bronze-ingestão-bruta)
  - [Silver](#silver-limpeza-e-padronização)
  - [Gold](#gold-perfil-sazonal-mensal)
- [Orquestração: Databricks Job](#-orquestração-databricks-job)
- [Dashboard](#-dashboard)
- [Esquema canônico](#-esquema-canônico)
- [Qualidade de dados](#-qualidade-de-dados)
- [Decisões de design](#-decisões-de-design)
- [Segurança](#-segurança)
- [Convenções de nomenclatura](#-convenções-de-nomenclatura)
- [Como reproduzir](#-como-reproduzir)
- [Operação e troubleshooting](#-operação-e-troubleshooting)
- [Limitações conhecidas e próximos passos](#-limitações-conhecidas-e-próximos-passos)

---

## 🏗️ Arquitetura

```mermaid
flowchart LR
    subgraph Fontes
        VC[Visual Crossing API<br/>JSON diário]
        BQ[Google BigQuery<br/>basedosdados.br_inmet_bdmep]
    end

    subgraph Ingestão["Ingestão · Azure Data Factory"]
        ADF[adf-fatmos-dev]
        KV[Key Vault<br/>kv-atmos-devwestus2-001]
    end

    subgraph Lake["ADLS Gen2 · safatmosdevwestus2001"]
        LND[(landing/<br/>JSON · CSV)]
    end

    subgraph DBX["Azure Databricks · catálogo atmos"]
        BRZ[(bronze<br/>Auto Loader)]
        SLV[(silver<br/>limpeza + esquema canônico)]
        GLD[(gold<br/>perfil sazonal mensal)]
        DSH[Dashboard ATMOS]
    end

    VC --> ADF
    BQ --> ADF
    KV -. segredos .-> ADF
    ADF --> LND
    LND --> BRZ --> SLV --> GLD --> DSH
```

| Camada | Tecnologia | Responsabilidade |
|---|---|---|
| Ingestão | Azure Data Factory | Coleta das fontes e gravação na *landing* |
| Armazenamento | ADLS Gen2 (container `atmos-landing-dev-001`) | Data Lake de todas as camadas |
| Bronze | Databricks Auto Loader + Delta | Cópia fiel da fonte com colunas de controle |
| Silver | PySpark + Delta | Tipagem, validação, esquema canônico e união das fontes |
| Gold | Spark SQL + Delta | Agregação analítica mensal |
| Consumo | Databricks AI/BI Dashboard | Visualização |
| Governança | Unity Catalog | Catálogo, schemas, volumes e permissões |

---

## 📡 Fontes de dados

| Fonte | Conteúdo | Granularidade | Período | Formato na landing |
|---|---|---|---|---|
| **INMET** via BigQuery ([Base dos Dados](https://basedosdados.org/)) | Microdados medidos pelas estações automáticas (`basedosdados.br_inmet_bdmep.microdados`) e cadastro de estações | Horária | 2018 a 2025 (carga histórica) | CSV |
| **Visual Crossing** ([Timeline API](https://www.visualcrossing.com/resources/documentation/weather-api/timeline-weather-api/)) | Temperatura, precipitação, umidade, vento, pressão, radiação e UV | Diária | 2026 até hoje (carga histórica + diária) | JSON |

As duas fontes se complementam: o INMET cobre o histórico, e a Visual Crossing mantém a série atualizada todos os dias.

Cidades carregadas:

| Cidade | Estação INMET | Código na Visual Crossing |
|---|---|---|
| João Pessoa (PB) | `A320` | `joaopessoa` |
| Brasília (DF) | `A001` | `brasilia` |

---

## 📁 Estrutura do repositório

Este repositório é a pasta Git do workspace Databricks. A numeração das pastas segue a ordem do pipeline.

```
atmos-databricks/
├── 01 - Create Bronze/
│   └── ingest_bronze.py                  # Notebook genérico de ingestão (Auto Loader)
├── 02 - Create Silver/
│   ├── transform_inmet.py                # Silver: INMET
│   ├── transform_visual_crossing.py      # Silver: Visual Crossing
│   └── transform_unified.py              # Silver: união e padronização das fontes
├── 03 - Create Gold/
│   └── perfil_sazonal_mensal.ipynb       # Gold: perfil climático mensal
├── 04 - Dashboard/
│   └── Dashboard ATMOS.lvdash.json       # Dashboard AI/BI
├── .gitignore
└── README.md
```

| Repositório | Conteúdo |
|---|---|
| **atmos-databricks** (este) | Processamento no Databricks: bronze, silver, gold e dashboard |
| [atmos-adf](https://github.com/FranciscoAssislsj/atmos-adf) | Ingestão no Azure Data Factory: linked services, datasets, pipelines e trigger |

O `atmos-adf` é versionado pela integração nativa do ADF com Git. A branch de colaboração é `main` e a de publicação é `adf-publish`.

**Branches deste repositório:** o desenvolvimento acontece na `dev`, e as mudanças chegam à `main` por Pull Request.

---

## 🔄 Ingestão: Azure Data Factory

### Artefatos

| Tipo | Nome | Função |
|---|---|---|
| Linked Service | `ls_adlsg2_atmos_dev` | Conexão com o Data Lake |
| Linked Service | `ls_akv_atmos_dev` | Conexão com o Key Vault |
| Linked Service | `ls_bigquery_inmet_dev` | Conexão com o BigQuery (chave da conta de serviço no Key Vault) |
| Linked Service | `ls_http_visualcrossing_dev` | Conexão HTTP com a API Visual Crossing |
| Dataset | `ds_json_visualcrossing_src_dev` / `ds_json_visualcrossing_landing_dev` | Origem e destino da Visual Crossing |
| Dataset | `ds_biquery_inmet_src_dev` / `ds_csv_inmet_landing_dev` | Origem e destino do INMET |
| Trigger | `tr_daily_visualcrossing_dev` | Execução diária, às 07:00 (horário de Brasília) |

### Pipelines

**`pl_ingest_visualcrossing_landing_dev_daily`**: busca os dados do dia atual de uma cidade.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `city` | string | `joaopessoa` |

Fluxo: `web_get_apikey` (lê a chave no Key Vault com Managed Identity) → `current_date` (`@utcNow('yyyy-MM-dd')`) → `copy_visualcrossing_to_landing`

**`pl_ingest_visualcrossing_landing_dev_history`**: carga histórica de um intervalo, com uma chamada à API por dia. Também serve para **recuperar dias que faltaram**.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `city` | string | `joaopessoa` |
| `startDate` | string | `2026-01-01` |
| `endDate` | string | `2026-12-12` |

Fluxo: `web_get_apikey` → `set_date_list` → `foreach_date` (10 cópias em paralelo) → `copy_visualcrossing_to_landing`

A lista de dias vem da diferença em *ticks* entre as duas datas (1 dia = 864.000.000.000 ticks):

```
@range(0, add(div(sub(ticks(pipeline().parameters.endDate), ticks(pipeline().parameters.startDate)), 864000000000), 1))
```

**`pl_ingest_inmet_landing_dev`**: extrai do BigQuery os microdados de uma estação, ano a ano.

| Parâmetro | Tipo | Exemplo |
|---|---|---|
| `id_estacao` | string | `A320` |
| `startYear` | int | `2018` |
| `endYear` | int | `2025` |

Fluxo: `set_year_list` → `foreach_ano` (5 cópias em paralelo) → `copy_inmet_to_landing`

```sql
select * from `basedosdados.br_inmet_bdmep.microdados`
WHERE id_estacao = '<id_estacao>' AND ano = <ano>
```

### Organização da landing

Particionamento no estilo Hive, com caminhos e nomes de arquivo em minúsculas e sem acentos:

```
atmos-landing-dev-001/
└── landing/
    ├── visualcrossing/
    │   └── {city}/year=YYYY/month=MM/day=DD/
    │       └── atmos_{city}_{yyyyMMddHHmmss}.json
    └── inmet/
        ├── estacao/
        └── microdados/{id_estacao}/ano=YYYY/
            └── atmos_{id_estacao}_{ano}_{yyyyMMddHHmmss}.csv
```

No Databricks, a landing é exposta pelo volume externo `atmos.bronze.landing`, no caminho `/Volumes/atmos/bronze/landing/`.

---

## ⚙️ Processamento: Azure Databricks

O Databricks acessa o ADLS por um **Access Connector** (Managed Identity), registrado no Unity Catalog como *storage credential* e *external location*. O catálogo `atmos` usa o container como `MANAGED LOCATION`.

| Schema | Tabelas |
|---|---|
| `atmos.bronze` | `inmet_estacao_raw`, `inmet_microdados_raw`, `visual_crossing_raw` |
| `atmos.silver` | `climate_inmet`, `climate_visual_crossing`, `climate_unified` |
| `atmos.gold` | `perfil_sazonal_mensal` |

### Bronze: ingestão bruta

**Notebook:** `ingest_bronze`. É genérico: o mesmo notebook atende as três tabelas, só mudando os parâmetros.

- Lê com **Auto Loader** (`cloudFiles`) e `trigger(availableNow=True)`: processa só os arquivos novos e encerra, em modo batch.
- O checkpoint registra os arquivos já lidos, então uma nova execução não duplica dados.
- `schemaEvolutionMode = addNewColumns` e `mergeSchema = true` absorvem colunas novas da fonte.
- Não transforma os dados. Só acrescenta colunas de controle: `ingestion_timestamp`, `source_system`, `file_name` e `ingestion_date`.
- Grava em Delta, particionado por `ingestion_date`.

| Parâmetro | Descrição |
|---|---|
| `source_system` | Sistema de origem (`inmet`, `visual_crossing`) |
| `source_path` | Diretório de entrada no volume |
| `file_format` | `csv` ou `json` |
| `target_table` | Tabela Delta de destino |
| `ingestion_date` | Data de processamento (`YYYY-MM-DD`) |
| `schema_location` | Onde o Auto Loader guarda o schema inferido |
| `checkpoint_location` | Checkpoint do stream |
| `allow_empty` | `true` = termina com sucesso quando não há arquivo novo. Usado nas fontes de carga histórica (INMET). Padrão: `false` |

### Silver: limpeza e padronização

| Notebook | Entrada | Saída | O que faz |
|---|---|---|---|
| `transform_inmet` | `inmet_microdados_raw` + `inmet_estacao_raw` | `climate_inmet` | Renomeia para o esquema canônico, tipa as colunas, junta o nome da cidade pelo cadastro de estações, valida faixas e remove duplicados por data, hora e estação |
| `transform_visual_crossing` | `visual_crossing_raw` | `climate_visual_crossing` | Converte o array `days` com schema explícito, explode um registro por dia, extrai a cidade do nome do arquivo, valida faixas e remove duplicados |
| `transform_unified` | as duas tabelas silver | `climate_unified` | **Padroniza** a Visual Crossing para os identificadores do INMET e une as fontes com `unionByName` |

**Por que padronizar na unified:** cada fonte identifica a mesma cidade de um jeito.

| Fonte | `id_estacao` | `cidade` |
|---|---|---|
| INMET | `A320` (código da estação) | `JOAO PESSOA` |
| Visual Crossing | `SBJP` (código do aeroporto) | `Joaopessoa` (do nome do arquivo) |

Sem padronização, a mesma cidade apareceria como duas séries na gold e no dashboard. A `climate_visual_crossing` fica fiel à fonte, e a `climate_unified` sai com os identificadores do INMET. Assim a regra fica num lugar só, no ponto em que as fontes se encontram.

Todas as tabelas silver são gravadas com `mode("overwrite")` + `replaceWhere` na partição `data_ingestao`. Rodar de novo a mesma data substitui a partição, sem duplicar.

### Gold: perfil sazonal mensal

**Notebook:** `perfil_sazonal_mensal`. Recria a tabela inteira (`CREATE OR REPLACE TABLE`) a partir da `climate_unified`, em **duas etapas**:

1. **Diária:** agrega o INMET, que é horário, para um registro por dia. Assim fica na mesma granularidade da Visual Crossing, que já é diária.
2. **Mensal:** calcula o perfil climático por estação, cidade, ano e mês.

| Coluna | Descrição |
|---|---|
| `id_estacao`, `cidade`, `ano`, `mes` | Chave da agregação |
| `temperatura_media_c` | Média das temperaturas médias diárias |
| `temperatura_maxima_media_c` | Média das máximas diárias |
| `temperatura_minima_media_c` | Média das mínimas diárias |
| `temperatura_maxima_abs_c` | Maior temperatura do mês |
| `temperatura_minima_abs_c` | Menor temperatura do mês |
| `precipitacao_total_mm` | Soma da precipitação diária do mês |
| `umidade_media_pct` | Média da umidade relativa diária |
| `pressao_media_hpa` | Média da pressão atmosférica diária |
| `amplitude_termica_media_c` | Média da amplitude térmica diária (máx − mín) |
| `dias_com_dados` | Quantidade de dias com registro no mês |
| `timestamp_processamento` | Momento do processamento (horário de São Paulo) |

---

## 🗓️ Orquestração: Databricks Job

```mermaid
flowchart LR
    BE[bronze_inmet_estacoes] --> SI[silver_inmet]
    BM[bronze_inmet_microdados] --> SI
    BV[bronze_visualcrossing] --> SV[silver_visualcrossing]
    SI --> SU[silver_unified]
    SV --> SU
    SU --> G[gold_perfil_sazonal_mensal]
    G --> D[Dashboard_ATMOS]
```

- **Parâmetro do job:** `ingestion_date`, que por padrão recebe a data da execução (`{{job.start_time.iso_date}}`) e é repassado a todas as tarefas.
- **Compute:** serverless.
- **Origem dos notebooks:** pasta Git, branch `main`.
- **Agendamento:** diário, **depois das 07:00** (horário de Brasília), para o arquivo do dia já estar na landing.
- **Parâmetros por tarefa:** as tarefas `bronze_inmet_*` recebem `allow_empty = true`.

---

## 📊 Dashboard

O **Dashboard ATMOS** (Databricks AI/BI) lê a `atmos.gold.perfil_sazonal_mensal` e é atualizado pela última tarefa do job. Mostra:

- Média de precipitação por ano e cidade.
- Perfil mensal de temperatura.
- Data e hora da última atualização (`timestamp_processamento`).

---

## 🧬 Esquema canônico

As duas fontes chegam à silver com as mesmas colunas e os mesmos tipos:

| Coluna | Tipo | Descrição | INMET | Visual Crossing |
|---|---|---|---|---|
| `data_observacao` | date | Data da medição | `data` | `days.datetime` |
| `hora_observacao` | string | Hora da medição | `hora` | `null` (fonte diária) |
| `id_estacao` | string | Código da estação (padrão INMET) | `id_estacao` | padronizado na unified |
| `cidade` | string | Nome da cidade (padrão INMET) | cadastro de estações | padronizado na unified |
| `sistema_origem` | string | Fonte do registro | `inmet` | `visual_crossing` |
| `temperatura_c` | double | Temperatura (°C) | `temperatura_bulbo_hora` | `temp` |
| `temperatura_max_c` | double | Temperatura máxima (°C) | `temperatura_max` | `tempmax` |
| `temperatura_min_c` | double | Temperatura mínima (°C) | `temperatura_min` | `tempmin` |
| `ponto_orvalho_c` | double | Ponto de orvalho (°C) | `temperatura_orvalho_hora` | `dew` |
| `umidade_pct` | double | Umidade relativa (%) | `umidade_rel_hora` | `humidity` |
| `umidade_max_pct` | double | Umidade máxima (%) | `umidade_rel_max` | `null` |
| `umidade_min_pct` | double | Umidade mínima (%) | `umidade_rel_min` | `null` |
| `pressao_hpa` | double | Pressão atmosférica (hPa) | `pressao_atm_hora` | `pressure` |
| `precipitacao_mm` | double | Precipitação (mm) | `precipitacao_total` | `precip` |
| `radiacao_solar_wm2` | double | Radiação solar (W/m²) | `radiacao_global` | `solarradiation` |
| `velocidade_vento_ms` | double | Velocidade do vento | `vento_velocidade` | `windspeed` |
| `rajada_vento_ms` | double | Rajada de vento | `vento_rajada_max` | `windgust` |
| `direcao_vento_graus` | double | Direção do vento (graus) | `vento_direcao` | `winddir` |
| `indice_uv` | double | Índice UV | `null` | `uvindex` |
| `data_ingestao` | date | Partição de processamento | parâmetro | parâmetro |

---

## ✅ Qualidade de dados

| Regra | Onde | Ação |
|---|---|---|
| `data_observacao` e `id_estacao` obrigatórios | Silver | Registro descartado |
| Temperatura entre −20 e 50 °C (máxima até 55 °C) | Silver | Valor anulado |
| Umidade entre 0 e 100 % | Silver | Valor anulado |
| Pressão entre 870 e 1050 hPa | Silver | Valor anulado |
| Precipitação negativa | Silver | Convertida para 0 |
| Vento entre 0 e 100 | Silver | Valor anulado |
| Radiação solar entre 0 e 4000 W/m² | Silver | Valor anulado |
| Duplicados por data, hora e estação | Silver | Removidos |
| Pelo menos um registro gravado por execução | Bronze e silver | A tarefa falha (`assert`). Na bronze, desativável com `allow_empty` |

Valores fora da faixa são **anulados**, não descartados. Assim o registro do dia continua valendo para as outras medidas.

---

## 🧠 Decisões de design

| Decisão | Motivo |
|---|---|
| **Um notebook bronze genérico** | Uma única lógica de ingestão para todas as fontes, configurada por parâmetros |
| **Auto Loader com `availableNow`** | Ingestão incremental com controle de arquivos já lidos, sem cluster ligado o tempo todo |
| **Idempotência com `replaceWhere`** | Reprocessar uma data substitui a partição em vez de duplicar |
| **Padronização na silver unified** | É responsabilidade da silver deixar as fontes no mesmo padrão. A gold e o dashboard recebem dados já consistentes |
| **Fonte original preservada** | `climate_visual_crossing` mantém os códigos da fonte, o que permite auditar e rastrear |
| **Gold em duas etapas** | Agregar o INMET (horário) para diário antes da média mensal evita que ele pese 24 vezes mais que a Visual Crossing |
| **`allow_empty` no INMET** | O INMET é carga histórica e não recebe arquivo novo todo dia. A falta de dado novo não deve parar o job |
| **Falha explícita na Visual Crossing** | Para a fonte diária, ficar sem arquivo indica problema na ingestão. O job falha para alertar |
| **Serverless** | Sem gestão de cluster e com custo só durante a execução |

---

## 🔐 Segurança

- **Nenhuma credencial no código.** A chave da Visual Crossing (`visualcrossing-api-key-dev`) e o JSON da conta de serviço do GCP (`adf-bigquery-reader`) ficam no Azure Key Vault.
- O ADF se autentica com **Managed Identity**:
  - Storage Account: papel **Storage Blob Data Contributor**.
  - Key Vault: Access Policy com **Get** e **List** em segredos.
- O Databricks acessa o ADLS por um **Access Connector** (Managed Identity) registrado no Unity Catalog. Não usa chaves de conta.
- A conta de serviço do GCP tem só os papéis necessários: **BigQuery Data Viewer**, **BigQuery Job User** e **BigQuery Read Session User**.

> Se uma chave de API for parar em qualquer arquivo versionado, gere uma nova na Visual Crossing e atualize o segredo no Key Vault.

---

## 🏷️ Convenções de nomenclatura

Os recursos Azure seguem o [Cloud Adoption Framework da Microsoft](https://learn.microsoft.com/azure/cloud-adoption-framework/ready/azure-best-practices/resource-naming).

| Artefato | Padrão | Exemplo |
|---|---|---|
| Recursos Azure | `prefixo-workload-ambiente-região-instância` | `rg-fatmos-dev-westus2-001` |
| Linked Service | `ls_conector_fonte_ambiente` | `ls_http_visualcrossing_dev` |
| Dataset | `ds_formato_fonte_papel_ambiente` | `ds_json_visualcrossing_src_dev` |
| Pipeline | `pl_ação_fonte_destino_ambiente[_modo]` | `pl_ingest_visualcrossing_landing_dev_daily` |
| Trigger | `tr_frequência_fonte_ambiente` | `tr_daily_visualcrossing_dev` |
| Tabela bronze | `<fonte>_raw` | `atmos.bronze.visual_crossing_raw` |
| Tabela silver | `climate_<fonte>` | `atmos.silver.climate_inmet` |
| Tabela gold | `<assunto_analítico>` | `atmos.gold.perfil_sazonal_mensal` |
| Colunas | `snake_case` em português, com unidade no sufixo | `precipitacao_mm`, `temperatura_c` |

---

## 🚀 Como reproduzir

Este passo a passo leva o projeto do zero até o dashboard funcionando. Siga na ordem: cada etapa depende da anterior.

> **Nomes dos recursos.** Os exemplos usam os nomes deste projeto (`safatmosdevwestus2001`, `kv-atmos-devwestus2-001` etc.). Nomes de Storage Account e Key Vault são únicos no mundo inteiro, então troque pelos seus e use os mesmos nomes em todas as etapas. Ao longo do guia, `<storage_account>`, `<key_vault>` e `<gcp_project_id>` indicam onde entra o seu nome.

### Visão geral

| Etapa | Onde | Resultado |
|---|---|---|
| [0. Pré-requisitos](#0-pré-requisitos) | — | Contas e acessos prontos |
| [1. Infraestrutura Azure](#1-infraestrutura-azure) | Portal Azure | Resource Group, Data Lake e Key Vault |
| [2. Credenciais das fontes](#2-credenciais-das-fontes) | Visual Crossing, Google Cloud, Key Vault | Segredos guardados no Key Vault |
| [3. Azure Data Factory](#3-azure-data-factory) | Portal Azure + ADF Studio | Pipelines de ingestão gravando na landing |
| [4. Carga inicial dos dados](#4-carga-inicial-dos-dados) | ADF Studio | Histórico do INMET e da Visual Crossing na landing |
| [5. Azure Databricks](#5-azure-databricks) | Portal Azure + Databricks | Workspace com acesso ao Data Lake pelo Unity Catalog |
| [6. Notebooks e job](#6-notebooks-e-job) | Databricks | Bronze, silver e gold processadas |
| [7. Dashboard](#7-dashboard) | Databricks | Dashboard publicado |
| [8. Validação](#8-validação) | Databricks SQL | Conferência de ponta a ponta |

---

### 0. Pré-requisitos

| Item | Observação |
|---|---|
| Assinatura Azure | Com permissão de **Owner** (ou **Contributor** + **User Access Administrator**) para criar recursos e atribuir papéis |
| Conta no GitHub | Para versionar o Data Factory e os notebooks |
| Projeto no Google Cloud | Com a API do BigQuery habilitada. As consultas à base pública do INMET são cobradas no seu projeto, que tem uma cota gratuita mensal de processamento |
| Conta na [Visual Crossing](https://www.visualcrossing.com/sign-up) | O plano gratuito tem limite diário de registros: carregue o histórico em partes se precisar de mais dias do que o limite |
| [Postman](https://www.postman.com/) ou `curl` | Opcional, para testar a API |

Faça um **fork** (ou clone) destes dois repositórios para a sua conta:

- [atmos-adf](https://github.com/FranciscoAssislsj/atmos-adf): artefatos do Data Factory.
- [atmos-databricks](https://github.com/FranciscoAssislsj/atmos-databricks): notebooks, gold e dashboard.

---

### 1. Infraestrutura Azure

Tudo no portal Azure, na mesma região (este projeto usa **West US 2**).

**1.1. Resource Group**

1. *Resource groups → Create*.
2. Nome: `rg-fatmos-dev-westus2-001`. Região: West US 2.

**1.2. Storage Account (Data Lake)**

1. *Storage accounts → Create*, dentro do Resource Group.
2. Nome: `<storage_account>` (ex.: `safatmosdevwestus2001`, só letras minúsculas e números).
3. *Primary service*: **Azure Blob Storage or Azure Data Lake Storage Gen2**.
4. *Performance*: **Standard**. *Redundancy*: **LRS**.
5. Na aba *Advanced*, marque **Enable hierarchical namespace**. É isso que transforma a Storage Account num Data Lake (ADLS Gen2).
6. Depois de criada, em *Data storage → Containers*, crie o container **`atmos-landing-dev-001`**.

**1.3. Key Vault**

1. *Key vaults → Create*, dentro do Resource Group.
2. Nome: `<key_vault>` (ex.: `kv-atmos-devwestus2-001`).
3. Em *Access configuration*, escolha **Vault access policy**. As etapas seguintes usam *Access policies*.

---

### 2. Credenciais das fontes

**2.1. Chave da Visual Crossing**

1. Crie a conta e copie a chave em [Account](https://www.visualcrossing.com/account/).
2. Teste a API no navegador, no Postman ou com `curl`:

   ```
   https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/joaopessoa/2026-01-01?unitGroup=metric&include=days&key=<SUA_CHAVE>
   ```

3. No Key Vault, em *Objects → Secrets → Generate/Import*, crie o segredo **`visualcrossing-api-key-dev`** com a chave.

> Nunca cole a chave em arquivos do repositório. Se isso acontecer, gere uma chave nova na Visual Crossing e atualize o segredo.

**2.2. Conta de serviço do Google Cloud**

1. No Google Cloud, em *IAM & Admin → Service Accounts → Create service account*, crie uma conta (ex.: `adf-bigquery-reader`).
2. Dê a ela os papéis **BigQuery Data Viewer**, **BigQuery Job User** e **BigQuery Read Session User**.
3. Na conta criada, em *Keys → Add key → Create new key*, gere uma chave **JSON** e baixe o arquivo.
4. No Key Vault, crie o segredo **`adf-bigquery-reader`** com o **conteúdo inteiro** do JSON.
5. Apague o arquivo JSON do seu computador.

---

### 3. Azure Data Factory

**3.1. Criar o Data Factory e ligar ao Git**

1. *Data factories → Create*, dentro do Resource Group (ex.: `adf-fatmos-dev`).
2. Abra o **ADF Studio** e vá em *Manage → Git configuration → Configure*:
   - Repositório: o seu fork do `atmos-adf`.
   - *Collaboration branch*: `main`. *Publish branch*: `adf-publish`.
   - Marque a opção de **importar os recursos existentes** do repositório.

Com isso, os linked services, datasets, pipelines e o trigger aparecem no ADF Studio. Falta só apontá-los para os seus recursos.

> Sempre edite e publique a partir da branch `main`. A `adf-publish` é gerada automaticamente pelo **Publish** e não deve ser editada.

**3.2. Dar permissões à Managed Identity do ADF**

O ADF se autentica com a própria identidade (Managed Identity), sem senhas:

| Recurso | Onde | Permissão |
|---|---|---|
| Storage Account | *Access control (IAM) → Add role assignment* | Papel **Storage Blob Data Contributor** para o Data Factory |
| Key Vault | *Access policies → Create* | **Get** e **List** em *Secret permissions*, com o Data Factory como *principal* |

**3.3. Ajustar os linked services** (*Manage → Linked services*)

| Linked service | Tipo | Configuração |
|---|---|---|
| `ls_akv_atmos_dev` | Azure Key Vault | Base URL: `https://<key_vault>.vault.azure.net/`. Autenticação: Managed Identity |
| `ls_adlsg2_atmos_dev` | Azure Data Lake Storage Gen2 | Storage Account: `<storage_account>`. Autenticação: **System-assigned managed identity** |
| `ls_http_visualcrossing_dev` | HTTP | Base URL: `https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/`. Autenticação: **Anonymous** (a chave vai na URL de cada chamada) |
| `ls_bigquery_inmet_dev` | Google BigQuery | Project ID: `<gcp_project_id>`. Autenticação: **Service authentication**, com a chave lida do Key Vault (segredo `adf-bigquery-reader`) |

Use **Test connection** em cada um antes de seguir.

**3.4. Conferir datasets e pipelines**

Os datasets e pipelines vêm prontos do repositório. Confira os pontos que dependem do seu ambiente:

- **Web activity `web_get_apikey`** (nas duas pipelines da Visual Crossing):
  - URL: `https://<key_vault>.vault.azure.net/secrets/visualcrossing-api-key-dev?api-version=7.4`
  - Method: `GET`. Authentication: **System-assigned managed identity**. Resource: `https://vault.azure.net`.
  - Em *General*, marque **Secure output**, para a chave não aparecer nos logs de execução.
- **Copy activities**: o *source* lê a chave com `@activity('web_get_apikey').output.value`.
- **Caminhos na landing** (dataset de destino da Visual Crossing):

  ```
  @concat('landing/visualcrossing/', dataset().city, '/year=', formatDateTime(dataset().date, 'yyyy'), '/month=', formatDateTime(dataset().date, 'MM'), '/day=', formatDateTime(dataset().date, 'dd'))
  ```

  Nome do arquivo:

  ```
  @concat('atmos_', pipeline().parameters.city, '_', formatDateTime(utcNow(), 'yyyyMMddHHmmss'), '.json')
  ```

- **Nome da cidade:** use sempre minúsculas, sem espaços e sem acentos (ex.: `joaopessoa`, `brasilia`). Esse nome vira o caminho na landing e o nome da cidade na silver.

**3.5. Trigger diário**

Em *Manage → Triggers*, abra o `tr_daily_visualcrossing_dev`:

1. *Recurrence*: todo **1 dia**, às **07:00**, fuso **Brasília (UTC−3)**.
2. **Não** marque *Specify an end date*. Com data de término, o trigger para de disparar sem avisar.
3. Em *Parameters*, informe a cidade (`city`), por exemplo `joaopessoa`.
4. Status: **Started**.

**3.6. Publicar**

Clique em **Publish all**, na branch `main`. Só o que está publicado roda no serviço; o trigger, em especial, só dispara depois do Publish.

---

### 4. Carga inicial dos dados

No ADF Studio, abra cada pipeline e use **Add trigger → Trigger now** (ou **Debug**). Acompanhe em *Monitor → Pipeline runs*.

**4.1. INMET: cadastro de estações**

Carregue o cadastro de estações do INMET (tabela `basedosdados.br_inmet_bdmep.estacao` no BigQuery) para a pasta `landing/inmet/estacao/` do container, em CSV. Ele é usado na silver para trazer o nome da cidade de cada estação. Para isso, use uma Copy activity com o linked service do BigQuery como origem e um dataset CSV no ADLS como destino, no mesmo padrão da pipeline de microdados.

**4.2. INMET: microdados**

Rode `pl_ingest_inmet_landing_dev` uma vez por estação:

| Parâmetro | Exemplo (João Pessoa) | Exemplo (Brasília) |
|---|---|---|
| `id_estacao` | `A320` | `A001` |
| `startYear` | `2018` | `2018` |
| `endYear` | `2025` | `2025` |

Para descobrir o código da estação de outra cidade, consulte a tabela de estações no BigQuery.

**4.3. Visual Crossing: histórico**

Rode `pl_ingest_visualcrossing_landing_dev_history` uma vez por cidade:

| Parâmetro | Exemplo |
|---|---|
| `city` | `joaopessoa` |
| `startDate` | `2026-01-01` |
| `endDate` | data de ontem, no formato `YYYY-MM-DD` |

**4.4. Conferir a landing**

No portal Azure, em *Storage account → Containers → atmos-landing-dev-001*, devem existir:

```
landing/inmet/estacao/...
landing/inmet/microdados/a320/ano=2018/ ... ano=2025/
landing/visualcrossing/joaopessoa/year=2026/month=01/day=01/ ...
```

---

### 5. Azure Databricks

**5.1. Workspace**

1. *Azure Databricks → Create*, dentro do Resource Group.
2. *Pricing tier*: **Premium**. O Unity Catalog exige o plano Premium.
3. Abra o workspace (*Launch workspace*).

**5.2. Access Connector**

O Access Connector é a identidade que o Databricks usa para acessar o Data Lake.

1. No portal Azure, *Access Connector for Azure Databricks → Create*, dentro do Resource Group.
2. Na Storage Account, em *Access control (IAM) → Add role assignment*, dê ao Access Connector o papel **Storage Blob Data Contributor**.
3. Copie o **Resource ID** do Access Connector (fica em *Properties*).

**5.3. Storage credential e external location (Unity Catalog)**

No Databricks, em *Catalog → External data*:

1. *Credentials → Create credential*:
   - Tipo: **Azure Managed Identity**.
   - Access connector ID: o Resource ID copiado acima.
2. *External locations → Create external location*:
   - URL: `abfss://atmos-landing-dev-001@<storage_account>.dfs.core.windows.net/`
   - Credential: a criada no passo anterior.
   - Clique em **Test connection**. Todos os itens devem ficar verdes.

**5.4. Ligar o GitHub**

1. Em *Settings → Linked accounts*, conecte a sua conta do GitHub.
2. Em *Workspace → Create → Git folder*, informe a URL do seu fork do `atmos-databricks`.
3. Crie e use a branch **`dev`** para desenvolver. Leve as mudanças para a `main` por Pull Request.

**5.5. Ajustar o nome da Storage Account nos notebooks**

Os notebooks criam o catálogo, os schemas e o volume na primeira execução. Troque, nos notebooks, o nome da Storage Account do projeto pelo seu:

```sql
CREATE CATALOG IF NOT EXISTS ATMOS
  MANAGED LOCATION 'abfss://atmos-landing-dev-001@<storage_account>.dfs.core.windows.net/';

CREATE EXTERNAL VOLUME IF NOT EXISTS ATMOS.BRONZE.LANDING
  LOCATION 'abfss://atmos-landing-dev-001@<storage_account>.dfs.core.windows.net/landing'
```

O catálogo e o volume podem ser criados à mão no *Catalog Explorer*, se você preferir.

---

### 6. Notebooks e job

**6.1. Padronização das cidades**

Se você carregou uma cidade diferente de João Pessoa, inclua-a na célula de padronização do `02 - Create Silver/transform_unified`. Sem isso, a mesma cidade aparece duas vezes na gold e no dashboard. Veja [Limitações conhecidas](#-limitações-conhecidas-e-próximos-passos).

**6.2. Criar o job**

Em *Jobs & Pipelines → Create → Job*, crie o job **`Pipeline_ATMOS`** com as tarefas, dependências e parâmetros abaixo. A definição está no formato de Declarative Automation Bundles (DABs): você pode usar os valores dela para montar o job pela interface, ou fazer o deploy com `databricks bundle deploy`. Troque a URL do Git e os IDs do warehouse e do dashboard pelos seus. O `dashboard_task` só pode ser incluído depois da [etapa 7](#7-dashboard); até lá, deixe a tarefa `Dashboard_ATMOS` de fora.

```yaml
resources:
  jobs:
    Pipeline_ATMOS:
      name: Pipeline_ATMOS
      parameters:
        - name: ingestion_date
          default: "{{job.start_time.iso_date}}"
      schedule:
        quartz_cron_expression: "0 0 8 * * ?"     # todo dia às 08:00, depois da ingestão do ADF
        timezone_id: America/Sao_Paulo
      git_source:
        git_url: https://github.com/<seu-usuario>/atmos-databricks.git
        git_provider: gitHub
        git_branch: main
      tasks:
        - task_key: bronze_inmet_estacoes
          notebook_task:
            notebook_path: 01 - Create Bronze/ingest_bronze
            source: GIT
            base_parameters:
              source_system: inmet
              source_path: /Volumes/atmos/bronze/landing/inmet/estacao/
              file_format: csv
              target_table: atmos.bronze.inmet_estacao_raw
              ingestion_date: "{{job.parameters.ingestion_date}}"
              schema_location: /Volumes/atmos/bronze/landing/_schema/inmet/estacao
              checkpoint_location: /Volumes/atmos/bronze/landing/_checkpoint/inmet/estacao
              allow_empty: "true"
        - task_key: bronze_inmet_microdados
          notebook_task:
            notebook_path: 01 - Create Bronze/ingest_bronze
            source: GIT
            base_parameters:
              source_system: inmet
              source_path: /Volumes/atmos/bronze/landing/inmet/microdados/
              file_format: csv
              target_table: atmos.bronze.inmet_microdados_raw
              ingestion_date: "{{job.parameters.ingestion_date}}"
              schema_location: /Volumes/atmos/bronze/landing/_schema/inmet/microdados
              checkpoint_location: /Volumes/atmos/bronze/landing/_checkpoint/inmet/microdados
              allow_empty: "true"
        - task_key: bronze_visualcrossing
          notebook_task:
            notebook_path: 01 - Create Bronze/ingest_bronze
            source: GIT
            base_parameters:
              source_system: visual_crossing
              source_path: /Volumes/atmos/bronze/landing/visualcrossing/
              file_format: json
              target_table: atmos.bronze.visual_crossing_raw
              ingestion_date: "{{job.parameters.ingestion_date}}"
              schema_location: /Volumes/atmos/bronze/landing/_schema/visual_crossing
              checkpoint_location: /Volumes/atmos/bronze/landing/_checkpoint/visual_crossing
        - task_key: silver_inmet
          depends_on:
            - task_key: bronze_inmet_estacoes
            - task_key: bronze_inmet_microdados
          notebook_task:
            notebook_path: 02 - Create Silver/transform_inmet
            source: GIT
            base_parameters:
              ingestion_date: "{{job.parameters.ingestion_date}}"
        - task_key: silver_visualcrossing
          depends_on:
            - task_key: bronze_visualcrossing
          notebook_task:
            notebook_path: 02 - Create Silver/transform_visual_crossing
            source: GIT
            base_parameters:
              ingestion_date: "{{job.parameters.ingestion_date}}"
        - task_key: silver_unified
          depends_on:
            - task_key: silver_inmet
            - task_key: silver_visualcrossing
          notebook_task:
            notebook_path: 02 - Create Silver/transform_unified
            source: GIT
            base_parameters:
              ingestion_date: "{{job.parameters.ingestion_date}}"
        - task_key: gold_perfil_sazonal_mensal
          depends_on:
            - task_key: silver_unified
          notebook_task:
            notebook_path: 03 - Create Gold/perfil_sazonal_mensal
            source: GIT
        - task_key: Dashboard_ATMOS
          depends_on:
            - task_key: gold_perfil_sazonal_mensal
          dashboard_task:
            dashboard_id: <id_do_dashboard>
            warehouse_id: <id_do_sql_warehouse>
            subscription: {}
```

As tarefas sem `cluster` definido rodam em **serverless**.

**6.3. Primeira execução**

Clique em **Run now**. Na primeira execução, o Auto Loader lê todo o histórico da landing e grava tudo com a data de hoje em `ingestion_date`. Todas as tarefas devem terminar como **Succeeded**.

Nas execuções seguintes, as bronzes do INMET terminam com a mensagem "Sem arquivos novos..." (é o esperado, graças ao `allow_empty`), e a Visual Crossing processa só o arquivo do dia.

---

### 7. Dashboard

1. Em *Dashboards → Create → Import dashboard from file*, importe `04 - Dashboard/Dashboard ATMOS.lvdash.json`.
2. Escolha um **SQL warehouse** (o serverless serve).
3. Confira se o dataset aponta para `atmos.gold.perfil_sazonal_mensal` e clique em **Publish**.
4. Volte ao job e inclua a tarefa `Dashboard_ATMOS` com o ID do dashboard (está na URL dele) e o ID do warehouse.

---

### 8. Validação

Rode estas consultas num SQL Editor para conferir o pipeline de ponta a ponta:

```sql
-- 1. A bronze recebeu dados de todas as fontes?
SELECT 'inmet_microdados' AS tabela, count(*) AS linhas FROM atmos.bronze.inmet_microdados_raw
UNION ALL SELECT 'inmet_estacao', count(*) FROM atmos.bronze.inmet_estacao_raw
UNION ALL SELECT 'visual_crossing', count(*) FROM atmos.bronze.visual_crossing_raw;

-- 2. Cada cidade aparece uma única vez, com as duas fontes?
SELECT cidade, id_estacao, sistema_origem, min(data_observacao) AS de, max(data_observacao) AS ate
FROM atmos.silver.climate_unified
GROUP BY ALL
ORDER BY cidade, de;

-- 3. A gold cobre todos os anos?
SELECT cidade, ano, count(*) AS meses
FROM atmos.gold.perfil_sazonal_mensal
GROUP BY ALL
ORDER BY cidade, ano;
```

**Resultado esperado:**

- Na consulta 2, cada cidade tem **um único** `cidade` / `id_estacao`, com o INMET de 2018 a 2025 e a Visual Crossing de 2026 em diante.
- Na consulta 3, 12 meses por ano no histórico, e os meses até o atual no ano corrente.
- No dashboard, cada cidade aparece como uma única série, sem legendas duplicadas.

No dia seguinte, confira se o trigger do ADF disparou às 07:00 (*Monitor → Trigger runs*) e se o job rodou às 08:00 com sucesso.

### Custos e limpeza

- O Databricks serverless e o ADF cobram só durante as execuções. O Data Lake e o Key Vault têm custo baixo para este volume.
- Para apagar tudo, exclua o Resource Group `rg-fatmos-dev-westus2-001`, o que remove todos os recursos Azure de uma vez. No Google Cloud, apague a chave da conta de serviço.

---

## 🛠️ Operação e troubleshooting

| Sintoma | Causa provável | Solução |
|---|---|---|
| `AssertionError: Nenhum registro gravado em atmos.bronze.inmet_*` | Não há arquivo novo do INMET, que é carga histórica | Passe `allow_empty = true` nas tarefas `bronze_inmet_*` |
| `AssertionError: Nenhum registro gravado em atmos.bronze.visual_crossing_raw` | O arquivo do dia não chegou na landing | Veja se o trigger do ADF está **Started**, publicado e sem data de término, e se o job roda depois das 07:00 |
| Faltam dias na landing (`day=DD`) | O trigger não disparou | Rode `pl_ingest_visualcrossing_landing_dev_history` com o intervalo que faltou e depois o job |
| A mesma cidade aparece duas vezes no dashboard | Identificadores diferentes entre as fontes | Inclua a cidade na padronização do `transform_unified` e corrija o histórico com `UPDATE` em `climate_unified` |
| Tarefas como **Upstream failed** | Uma tarefa anterior falhou | Corrija a causa e use **Repair run** no job |

Para conferir a padronização:

```sql
SELECT sistema_origem, id_estacao, cidade, count(*) AS linhas
FROM atmos.silver.climate_unified
GROUP BY ALL
ORDER BY cidade, sistema_origem;
```

Para desfazer uma alteração numa tabela Delta:

```sql
DESCRIBE HISTORY atmos.silver.climate_unified;
RESTORE TABLE atmos.silver.climate_unified TO VERSION AS OF <versao>;
```

---

## 🧭 Limitações conhecidas e próximos passos

- [ ] **Padronização genérica de cidades.** Hoje a regra do `transform_unified` está escrita para João Pessoa. Brasília e as próximas cidades precisam de uma correspondência geral, por exemplo comparando os nomes normalizados com o cadastro de estações do INMET.
- [ ] **Fontes com metodologias diferentes.** O INMET é medido numa estação. A Visual Crossing é um dado modelado e interpolado de várias estações. A série unificada é contínua, mas a troca de fonte entre 2025 e 2026 deve ser considerada na análise.
- [ ] **INMET em Parquet.** A landing usa CSV para facilitar a inspeção. Em produção, o formato recomendado é Parquet.
- [ ] **Ambientes `hml` e `prd`.** Hoje existe só `dev`. Os nomes de recursos já seguem o padrão com sufixo de ambiente.
- [ ] **Deploy como código.** Versionar o job e o dashboard com Declarative Automation Bundles (DABs).
- [ ] **Alertas.** Notificação por e-mail ou webhook quando o job ou a pipeline diária do ADF falharem.
- [ ] **Testes de dados.** Formalizar as regras de qualidade com expectativas (por exemplo, Lakeflow Declarative Pipelines) e registrar as métricas.
