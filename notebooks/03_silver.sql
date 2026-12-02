-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Silver · eventos consolidados
-- MAGIC A chave é `(fonte, id)`. Uma execução lê os dois snapshots Bronze e aplica apenas revisões mais recentes.

-- COMMAND ----------

SET TIME ZONE 'UTC';

CREATE SCHEMA IF NOT EXISTS sismos.silver;

CREATE TABLE IF NOT EXISTS sismos.silver.eventos (
    fonte STRING NOT NULL,
    id STRING NOT NULL,
    evento_em TIMESTAMP,
    atualizado_em TIMESTAMP,
    magnitude DOUBLE,
    tipo_magnitude STRING,
    lugar STRING,
    longitude DOUBLE,
    latitude DOUBLE,
    profundidade_km DOUBLE,
    tipo STRING,
    status STRING,
    tsunami BOOLEAN,
    significancia INT,
    rede STRING,
    alerta STRING,
    url STRING,
    _arquivo_origem STRING,
    _atualizado_na_silver TIMESTAMP,
    CONSTRAINT eventos_pk PRIMARY KEY (fonte, id)
)
USING DELTA
COMMENT 'Revisão mais recente de cada evento de uma fonte, com datas em UTC e profundidade em quilômetros.'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- COMMAND ----------

MERGE INTO sismos.silver.eventos AS destino
USING (
    WITH usgs AS (
        SELECT 'usgs' AS fonte,
               item.id AS id,
               timestamp_millis(item.properties.time) AS evento_em,
               timestamp_millis(item.properties.updated) AS atualizado_em,
               item.properties.mag AS magnitude,
               lower(item.properties.magType) AS tipo_magnitude,
               item.properties.place AS lugar,
               try_element_at(item.geometry.coordinates, 1) AS longitude,
               try_element_at(item.geometry.coordinates, 2) AS latitude,
               try_element_at(item.geometry.coordinates, 3) AS profundidade_km,
               item.properties.type AS tipo,
               item.properties.status AS status,
               item.properties.tsunami = 1 AS tsunami,
               try_cast(item.properties.sig AS INT) AS significancia,
               item.properties.net AS rede,
               item.properties.alert AS alerta,
               item.properties.url AS url,
               _source_file AS _arquivo_origem,
               _ingested_at AS ingerido_em
        FROM sismos.bronze.usgs_raw
        LATERAL VIEW explode(features) AS item
    ),
    emsc AS (
        SELECT 'emsc' AS fonte,
               item.id AS id,
               try_cast(item.properties.time AS TIMESTAMP) AS evento_em,
               try_cast(item.properties.lastupdate AS TIMESTAMP) AS atualizado_em,
               item.properties.mag AS magnitude,
               lower(item.properties.magtype) AS tipo_magnitude,
               item.properties.flynn_region AS lugar,
               item.properties.lon AS longitude,
               item.properties.lat AS latitude,
               item.properties.depth AS profundidade_km,
               CASE
                   WHEN item.properties.evtype IN ('ke', 'fe') THEN 'earthquake'
                   ELSE concat('emsc:', item.properties.evtype)
               END AS tipo,
               CAST(NULL AS STRING) AS status,
               CAST(NULL AS BOOLEAN) AS tsunami,
               CAST(NULL AS INT) AS significancia,
               item.properties.auth AS rede,
               CAST(NULL AS STRING) AS alerta,
               concat('https://www.seismicportal.eu/eventdetails.html?unid=', item.properties.unid) AS url,
               _source_file AS _arquivo_origem,
               _ingested_at AS ingerido_em
        FROM sismos.bronze.emsc_raw
        LATERAL VIEW explode(features) AS item
    ),
    normalizados AS (
        SELECT * FROM usgs
        UNION ALL
        SELECT * FROM emsc
    ),
    versoes AS (
        SELECT *,
               row_number() OVER (
                   PARTITION BY fonte, id
                   ORDER BY atualizado_em DESC NULLS LAST, ingerido_em DESC, _arquivo_origem DESC
               ) AS ordem
        FROM normalizados
        WHERE id IS NOT NULL
    )
    SELECT fonte, id, evento_em, atualizado_em, magnitude, tipo_magnitude, lugar,
           longitude, latitude, profundidade_km, tipo, status, tsunami, significancia,
           rede, alerta, url, _arquivo_origem, current_timestamp() AS _atualizado_na_silver
    FROM versoes
    WHERE ordem = 1
) AS origem
ON destino.fonte = origem.fonte AND destino.id = origem.id
WHEN MATCHED AND (
    origem.atualizado_em > destino.atualizado_em
    OR (destino.atualizado_em IS NULL AND origem.atualizado_em IS NOT NULL)
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

SELECT fonte,
       count(*) AS eventos,
       count(DISTINCT id) AS ids_distintos,
       count_if(evento_em IS NULL OR magnitude IS NULL) AS eventos_sem_hora_ou_magnitude
FROM sismos.silver.eventos
GROUP BY fonte
ORDER BY fonte;
