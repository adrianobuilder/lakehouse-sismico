-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold · frequência, magnitude e região
-- MAGIC As três agregações usam a mesma população da Silver e mantêm a fonte no grão.

-- COMMAND ----------

SET TIME ZONE 'UTC';

CREATE SCHEMA IF NOT EXISTS sismos.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Terremotos por mês
-- MAGIC O mês usa o instante do evento em UTC. Os catálogos podem registrar o mesmo terremoto.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
USING DELTA
COMMENT 'Frequência mensal, magnitudes média e máxima e total M5+ por catálogo de origem.'
AS
WITH terremotos AS (
    SELECT to_date(date_trunc('MONTH', evento_em)) AS mes, fonte, magnitude
    FROM sismos.silver.eventos
    WHERE tipo = 'earthquake'
)
SELECT mes,
       fonte,
       count(*) AS terremotos,
       round(avg(magnitude), 2) AS magnitude_media,
       max(magnitude) AS magnitude_max,
       count_if(magnitude >= 5) AS m5_ou_mais
FROM terremotos
GROUP BY mes, fonte;

-- COMMAND ----------

SELECT mes,
       fonte,
       terremotos,
       magnitude_media,
       magnitude_max,
       m5_ou_mais
FROM sismos.gold.terremotos_por_mes
ORDER BY mes, fonte;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Com que força: terremotos por magnitude e por fonte
-- MAGIC
-- MAGIC O grau inteiro é a parte inteira da magnitude. Por exemplo, o grau 4 cobre de 4,0 até abaixo de 5,0.
-- MAGIC O grau 2 começa em 2,5 porque esse foi o corte da extração. O percentual usa o total da própria fonte.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
COMMENT 'Terremotos por grau inteiro de magnitude e por fonte. O percentual usa o total de terremotos da própria fonte. Origem sismos.silver.eventos com tipo earthquake.'
AS
WITH por_grau AS (
    SELECT CAST(floor(magnitude) AS INT) AS grau,
           fonte,
           count(*) AS terremotos
    FROM sismos.silver.eventos
    WHERE tipo = 'earthquake'
    GROUP BY ALL
)
SELECT grau,
       fonte,
       terremotos,
       100.0 * terremotos / sum(terremotos) OVER (PARTITION BY fonte) AS percentual
FROM por_grau;

-- COMMAND ----------

SELECT grau,
       sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
       round(sum(percentual) FILTER (WHERE fonte = 'usgs'), 3) AS usgs_pct,
       sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc,
       round(sum(percentual) FILTER (WHERE fonte = 'emsc'), 3) AS emsc_pct
FROM sismos.gold.terremotos_por_magnitude
GROUP BY grau
ORDER BY grau;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC A lei de Gutenberg–Richter relaciona a magnitude com o número acumulado de terremotos de magnitude
-- MAGIC maior ou igual àquele grau. Uma razão próxima de 10 entre graus consecutivos é compatível com b próximo de 1.
-- MAGIC Em 2025, o padrão aparece a partir do grau 4 nos dois catálogos. Abaixo disso, pesam o corte de 2,5 e
-- MAGIC a cobertura desigual das redes para eventos menores. Na faixa mais alta, um único evento de grau 8
-- MAGIC em cada catálogo torna a última razão sensível à amostra.

-- COMMAND ----------

WITH acumulados AS (
    SELECT grau,
           fonte,
           sum(terremotos) OVER (
               PARTITION BY fonte ORDER BY grau
               RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
           ) AS terremotos_ou_mais
    FROM sismos.gold.terremotos_por_magnitude
    WHERE grau IS NOT NULL
)
SELECT atual.grau,
       atual.fonte,
       atual.terremotos_ou_mais,
       round(try_divide(atual.terremotos_ou_mais, seguinte.terremotos_ou_mais), 2) AS razao_para_grau_seguinte
FROM acumulados AS atual
LEFT JOIN acumulados AS seguinte
  ON seguinte.fonte = atual.fonte AND seguinte.grau = atual.grau + 1
ORDER BY atual.grau, atual.fonte;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Onde: terremotos por região e por fonte
-- MAGIC
-- MAGIC No USGS, tiramos o ano inicial e o sufixo Earthquake dos eventos nomeados e usamos o último trecho
-- MAGIC separado por vírgula. Tanto o local com distância de Petropavlovsk-Kamchatsky quanto o evento
-- MAGIC 2025 Kamchatka Peninsula, Russia Earthquake entram em RUSSIA. Sem vírgula, usamos o texto limpo inteiro.
-- MAGIC No EMSC, mantemos o rótulo Flinn–Engdahl inteiro, inclusive vírgulas e abreviações da fonte.
-- MAGIC Por isso, OFF EAST COAST OF KAMCHATKA e NEAR EAST COAST OF KAMCHATKA ficam em grupos próprios.
-- MAGIC Os rankings usam as regiões descritas por cada catálogo, que podem ter escalas geográficas diferentes.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
COMMENT 'Terremotos por região textual e por fonte. USGS usa o último trecho do local e EMSC mantém o rótulo Flinn–Engdahl. Inclui total de terremotos, total M5+, magnitude máxima e profundidade média em km.'
AS
WITH locais AS (
    SELECT fonte,
           magnitude,
           profundidade_km,
           trim(regexp_replace(lugar, r'\s+', ' ')) AS lugar
    FROM sismos.silver.eventos
    WHERE tipo = 'earthquake'
),
regioes AS (
    SELECT fonte,
           magnitude,
           profundidade_km,
           CASE fonte
               WHEN 'usgs' THEN element_at(
                   split(regexp_replace(regexp_replace(lugar, '^[0-9]{4} ', ''), '(?i) earthquake$', ''), ','),
                   -1
               )
               WHEN 'emsc' THEN lugar
               ELSE lugar
           END AS regiao
    FROM locais
),
normalizadas AS (
    SELECT fonte,
           coalesce(nullif(upper(trim(regiao)), ''), 'SEM REGIÃO') AS regiao,
           magnitude,
           profundidade_km
    FROM regioes
)
SELECT regiao,
       fonte,
       count(*) AS terremotos,
       count_if(magnitude >= 5) AS m5_ou_mais,
       max(magnitude) AS magnitude_max,
       round(avg(profundidade_km), 2) AS profundidade_media_km
FROM normalizadas
GROUP BY ALL;

-- COMMAND ----------

WITH ranking AS (
    SELECT fonte,
           regiao,
           terremotos,
           m5_ou_mais,
           magnitude_max,
           profundidade_media_km,
           row_number() OVER (
               PARTITION BY fonte ORDER BY m5_ou_mais DESC, terremotos DESC, regiao
           ) AS posicao
    FROM sismos.gold.terremotos_por_regiao
    WHERE m5_ou_mais > 0
)
SELECT fonte,
       posicao,
       regiao,
       terremotos,
       m5_ou_mais,
       magnitude_max,
       profundidade_media_km
FROM ranking
WHERE posicao <= 5
ORDER BY fonte, posicao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Conferências das três Gold
-- MAGIC
-- MAGIC Por fonte, as somas por mês, por magnitude e por região devem bater com a Silver filtrada.
-- MAGIC Os percentuais por magnitude devem somar 100% dentro de cada fonte.

-- COMMAND ----------

WITH totais AS (
    SELECT fonte, 'silver' AS origem, count(*) AS terremotos
    FROM sismos.silver.eventos
    WHERE tipo = 'earthquake'
    GROUP BY fonte
    UNION ALL
    SELECT fonte, 'mes', sum(terremotos) FROM sismos.gold.terremotos_por_mes GROUP BY fonte
    UNION ALL
    SELECT fonte, 'magnitude', sum(terremotos) FROM sismos.gold.terremotos_por_magnitude GROUP BY fonte
    UNION ALL
    SELECT fonte, 'regiao', sum(terremotos) FROM sismos.gold.terremotos_por_regiao GROUP BY fonte
),
lado_a_lado AS (
    SELECT fonte,
           max(terremotos) FILTER (WHERE origem = 'silver') AS na_silver,
           max(terremotos) FILTER (WHERE origem = 'mes') AS na_gold_mes,
           max(terremotos) FILTER (WHERE origem = 'magnitude') AS na_gold_magnitude,
           max(terremotos) FILTER (WHERE origem = 'regiao') AS na_gold_regiao
    FROM totais
    GROUP BY fonte
),
percentuais AS (
    SELECT fonte, sum(percentual) AS soma_percentual
    FROM sismos.gold.terremotos_por_magnitude
    GROUP BY fonte
)
SELECT fonte,
       na_silver,
       na_gold_mes,
       na_gold_magnitude,
       na_gold_regiao,
       round(soma_percentual, 6) AS soma_percentual,
       coalesce(na_silver = na_gold_mes
            AND na_silver = na_gold_magnitude
            AND na_silver = na_gold_regiao, false) AS bate,
       coalesce(abs(soma_percentual - 100) < 0.000001, false) AS percentual_bate
FROM lado_a_lado
LEFT JOIN percentuais USING (fonte)
ORDER BY fonte;
