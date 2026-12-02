# Lakehouse Sísmico no Databricks

Pipeline de engenharia de dados para analisar terremotos registrados pelo USGS e pelo EMSC. O projeto parte de respostas GeoJSON, padroniza os eventos em Delta Lake e produz três tabelas SQL para consultar frequência, magnitude e região.

**Tecnologias** · Databricks Free Edition, Unity Catalog, Delta Lake, Auto Loader, PySpark e SQL.

## Arquitetura

```mermaid
flowchart LR
    A["APIs FDSN · USGS e EMSC"] --> B["Landing · GeoJSON em volumes"]
    B --> C["Bronze · usgs_raw e emsc_raw"]
    C --> D["Silver · eventos"]
    D --> E["Gold · mês, magnitude e região"]
```

| Etapa | Implementação | Decisão |
| --- | --- | --- |
| Bronze | [`bronze_ingestao.py`](notebooks/bronze_ingestao.py) | Valida o volume de eventos via `/count` antes de salvar cada snapshot mensal. O Auto Loader usa um checkpoint por fonte e grava uma linha por arquivo. |
| Silver | [`03_silver.sql`](notebooks/03_silver.sql) | Expande os eventos, normaliza timestamps e campos por fonte e usa `MERGE` por `(fonte, id)`. A tabela conserva a revisão mais recente e tem Change Data Feed habilitado. |
| Gold | [`04_gold.sql`](notebooks/04_gold.sql) | Recalcula as agregações de terremotos por mês, grau inteiro de magnitude e região. A célula final reconcilia as três Gold com a Silver filtrada. |

## Resultados da carga de 2025

A extração inclui eventos de magnitude **≥ 2,5**. A Silver conserva os tipos recebidos. As Gold usam `tipo = 'earthquake'`.

| Fonte | Eventos na Silver | Terremotos em cada Gold | Magnitude ≥ 5 |
| --- | ---: | ---: | ---: |
| USGS | 29.323 | 29.080 | 2.129 |
| EMSC | 79.515 | 79.400 | 2.168 |

- **Frequência.** Julho teve o pico de eventos com magnitude ≥ 5 nas duas fontes, com **413** no USGS e **393** no EMSC.
- **Magnitude.** Os percentuais somaram 100% dentro de cada fonte. A queda da frequência acumulada se aproximou da ordem de dez por grau a partir de magnitude 4 neste recorte, compatível com o padrão de Gutenberg–Richter.
- **Região.** O USGS usa o último trecho do local após a vírgula, quando presente, com limpeza de títulos de eventos nomeados. O EMSC conserva o rótulo Flinn–Engdahl. O ranking mantém cada fonte no seu próprio recorte geográfico.

As fontes ficam lado a lado porque um mesmo terremoto pode estar nos dois catálogos. As contagens podem variar entre snapshots devido a revisões retroativas dos catálogos.

## Como executar

Use um workspace Databricks com Unity Catalog, compute compatível com Auto Loader e permissão para criar ou usar o catálogo `sismos`, seus schemas, volumes e tabelas. Importe os três arquivos da pasta [`notebooks/`](notebooks/) como notebooks.

1. Execute a **Bronze** uma vez com `fonte=usgs` e outra com `fonte=emsc`. Use `ano=2025` e `extrair=sim` para baixar os snapshots.
2. Execute a **Silver** depois que as duas tabelas Bronze estiverem disponíveis.
3. Execute a **Gold**. Na célula final, confira `bate` e `percentual_bate` para os dois catálogos.

Com `extrair=nao`, a Bronze usa arquivos já presentes em `/Volumes/sismos/bronze/landing/terremotos/<fonte>/ano=<AAAA>/mes=<MM>.geojson`. Cada execução processa os arquivos novos da fonte selecionada. O checkpoint e os snapshots mensais são preservados entre execuções. A extração trabalha com anos já encerrados em UTC.

## Escopo e créditos

Implementação de portfólio baseada nas práticas das aulas 1 a 3 do Lakehouse Sísmico, da trilha Engenheiro de Dados Pleno da Empregadados. O fluxo é executado sob demanda. A ingestão incremental de revisões e a orquestração são temas da aula 4. [Guia do curso](https://ckoliveiraa.github.io/lakehouse-sismico/) · [Repositório de referência](https://github.com/ckoliveiraa/lakehouse-sismico)

Os dados consultados vêm do USGS Earthquake Hazards Program e do EMSC-CSEM SeismicPortal. O repositório contém o código e os resultados agregados. [API do USGS](https://earthquake.usgs.gov/fdsnws/event/1/) · [API do EMSC](https://www.seismicportal.eu/fdsn-wsevent.html)
