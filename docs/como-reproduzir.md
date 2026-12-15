# 🚀 Como reproduzir o ATMOS do zero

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

Se você carregou uma cidade diferente de João Pessoa, inclua-a na célula de padronização do `02 - Create Silver/transform_unified`. Sem isso, a mesma cidade aparece duas vezes na gold e no dashboard. Veja [Limitações conhecidas](../README.md#-limitações-e-próximos-passos).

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

[← Voltar ao README](../README.md)
