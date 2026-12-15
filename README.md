# 🌦️ ATMOS: pipeline de dados climáticos na Azure

![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)

O ATMOS junta dados meteorológicos de duas fontes numa **série climática contínua por cidade**:

- o **INMET**, com o histórico medido pelas estações (2018 a 2025);
- a API **Visual Crossing**, com os dados diários de 2026 até hoje.

Os dados passam pela arquitetura medalhão no Azure Databricks e chegam a um dashboard atualizado todos os dias.

---

## 🏗️ Arquitetura

```mermaid
flowchart LR
    VC[Visual Crossing API] --> ADF[Azure Data Factory]
    BQ[INMET · BigQuery] --> ADF
    KV[Key Vault] -. segredos .-> ADF
    ADF --> LND[(ADLS Gen2<br/>landing)]
    LND --> BRZ[(bronze)] --> SLV[(silver)] --> GLD[(gold)] --> DSH[Dashboard]
```

| Etapa | Tecnologia | O que faz |
|---|---|---|
| Ingestão | Azure Data Factory + Key Vault | Busca as fontes e grava JSON/CSV na *landing* do Data Lake |
| Bronze | Auto Loader + Delta Lake | Lê só arquivos novos e guarda o dado bruto com colunas de controle |
| Silver | PySpark | Tipa, valida, leva as duas fontes a um esquema único e padroniza os identificadores de cidade |
| Gold | Spark SQL | Agrega o perfil climático mensal por cidade |
| Consumo | Databricks AI/BI Dashboard | Precipitação e temperatura por ano e cidade |
| Orquestração | Databricks Job (serverless) | Roda o pipeline todo dia, depois da ingestão |
| Governança | Unity Catalog | Catálogo `atmos`, schemas `bronze` / `silver` / `gold` e acesso ao Data Lake |

---

## 🗓️ Pipeline diário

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

O Data Factory traz o dado do dia às 07:00. O job do Databricks roda às 08:00 e atualiza bronze, silver, gold e dashboard em sequência.

---

## 🧠 Decisões de design

- **Um notebook bronze genérico**, configurado por parâmetros, atende todas as fontes.
- **Cargas idempotentes:** o Auto Loader não lê o mesmo arquivo duas vezes, e a silver grava com `replaceWhere`. Reprocessar uma data não duplica dados.
- **Padronização na silver:** a mesma cidade chega com códigos diferentes em cada fonte (`A320` no INMET, `SBJP` na Visual Crossing). A `climate_unified` converte tudo para o padrão do INMET, e a gold e o dashboard recebem dados consistentes.
- **Gold em duas etapas:** o INMET é horário e a Visual Crossing é diária. A gold agrega tudo por dia antes da média mensal, para as fontes pesarem igual.
- **Falhar só quando é problema:** a fonte diária (Visual Crossing) falha se não chegar arquivo. As de carga histórica (INMET) usam `allow_empty` e seguem sem dado novo.
- **Sem segredos no código:** chaves no Key Vault e acesso por Managed Identity.

---

## 📁 Estrutura

```
atmos-databricks/
├── 01 - Create Bronze/ingest_bronze.py            # Ingestão genérica com Auto Loader
├── 02 - Create Silver/
│   ├── transform_inmet.py                         # INMET → esquema canônico
│   ├── transform_visual_crossing.py               # Visual Crossing → esquema canônico
│   └── transform_unified.py                       # Padronização e união das fontes
├── 03 - Create Gold/perfil_sazonal_mensal.ipynb   # Perfil climático mensal
├── 04 - Dashboard/Dashboard ATMOS.lvdash.json     # Dashboard AI/BI
└── docs/
    ├── como-reproduzir.md                         # Passo a passo do zero + troubleshooting
    └── detalhes-tecnicos.md                       # Pipelines, esquema, qualidade e segurança
```

A ingestão no Data Factory está no repositório [atmos-adf](https://github.com/FranciscoAssislsj/atmos-adf).

---

## 🚀 Como reproduzir

Resumo do caminho:

1. Crie na Azure o Resource Group, a Storage Account (ADLS Gen2), o Key Vault e o Data Factory.
2. Guarde no Key Vault a chave da Visual Crossing e a credencial da conta de serviço do GCP.
3. Importe os pipelines do [atmos-adf](https://github.com/FranciscoAssislsj/atmos-adf), rode a carga histórica e publique o trigger diário.
4. No Databricks, configure o Access Connector, a external location e a pasta Git deste repositório.
5. Crie o job, rode, e importe o dashboard.

O guia completo, com cada configuração, o YAML do job e as consultas de validação, está em **[docs/como-reproduzir.md](docs/como-reproduzir.md)**.

---

## 📚 Documentação

| Documento | Conteúdo |
|---|---|
| [Como reproduzir](docs/como-reproduzir.md) | Passo a passo do zero até o dashboard, validação e troubleshooting |
| [Detalhes técnicos](docs/detalhes-tecnicos.md) | Pipelines do Data Factory, tabelas de cada camada, esquema canônico, regras de qualidade, segurança e nomenclatura |

---

## 🧭 Limitações e próximos passos

- [ ] Padronização genérica de cidades. Hoje a regra da silver unified está escrita para João Pessoa.
- [ ] O INMET é medido numa estação, e a Visual Crossing é um dado interpolado. A troca de fonte entre 2025 e 2026 deve ser considerada na análise.
- [ ] Ambientes `hml` e `prd`, e deploy do job e do dashboard com Declarative Automation Bundles.
- [ ] Alertas de falha no job e na pipeline diária do Data Factory.
- [ ] INMET em Parquet na landing, no lugar de CSV.
