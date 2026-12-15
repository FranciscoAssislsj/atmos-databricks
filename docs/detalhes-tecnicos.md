# 🔧 Detalhes técnicos do ATMOS

Referência completa de cada camada. Para a visão geral, veja o [README](../README.md).

- [Ingestão: Azure Data Factory](#ingestão-azure-data-factory)
- [Processamento: Azure Databricks](#processamento-azure-databricks)
- [Esquema canônico](#esquema-canônico)
- [Qualidade de dados](#qualidade-de-dados)
- [Segurança](#segurança)
- [Convenções de nomenclatura](#convenções-de-nomenclatura)

---

## Ingestão: Azure Data Factory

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

## Processamento: Azure Databricks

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

## Esquema canônico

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

## Qualidade de dados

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

## Segurança

- **Nenhuma credencial no código.** A chave da Visual Crossing (`visualcrossing-api-key-dev`) e o JSON da conta de serviço do GCP (`adf-bigquery-reader`) ficam no Azure Key Vault.
- O ADF se autentica com **Managed Identity**:
  - Storage Account: papel **Storage Blob Data Contributor**.
  - Key Vault: Access Policy com **Get** e **List** em segredos.
- O Databricks acessa o ADLS por um **Access Connector** (Managed Identity) registrado no Unity Catalog. Não usa chaves de conta.
- A conta de serviço do GCP tem só os papéis necessários: **BigQuery Data Viewer**, **BigQuery Job User** e **BigQuery Read Session User**.

> Se uma chave de API for parar em qualquer arquivo versionado, gere uma nova na Visual Crossing e atualize o segredo no Key Vault.

---

## Convenções de nomenclatura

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

[← Voltar ao README](../README.md)
