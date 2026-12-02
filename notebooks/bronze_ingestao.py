# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · ingestão de terremotos
# MAGIC Uma execução ingere uma fonte. Os arquivos mensais completos ficam em um volume do Unity Catalog.

# COMMAND ----------

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import functions as F

# COMMAND ----------

CATALOGO = "sismos"
FONTES = {
    "usgs": ("https://earthquake.usgs.gov/fdsnws/event/1", "geojson"),
    "emsc": ("https://www.seismicportal.eu/fdsnws/event/1", "json"),
}
PROPRIEDADES = {
    "usgs": """
        time: BIGINT, updated: BIGINT, mag: DOUBLE, magType: STRING, place: STRING,
        type: STRING, status: STRING, tsunami: BIGINT, sig: BIGINT, net: STRING,
        alert: STRING, url: STRING
    """,
    "emsc": """
        time: STRING, lastupdate: STRING, mag: DOUBLE, magtype: STRING, flynn_region: STRING,
        evtype: STRING, lon: DOUBLE, lat: DOUBLE, depth: DOUBLE, auth: STRING, unid: STRING
    """,
}

# COMMAND ----------

def parametros_do_mes(ano, mes, formato):
    inicio = datetime(ano, mes, 1, tzinfo=timezone.utc)
    proximo = datetime(ano + (mes == 12), mes % 12 + 1, 1, tzinfo=timezone.utc)
    fim = proximo - timedelta(milliseconds=1)
    return {
        "format": formato,
        "starttime": inicio.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "endtime": fim.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "minmagnitude": 2.5,
    }


def ler_colecao(conteudo):
    resposta = json.loads(conteudo)
    if resposta.get("type") != "FeatureCollection" or not isinstance(resposta.get("features"), list):
        raise ValueError("A resposta não é uma FeatureCollection GeoJSON.")
    total = len(resposta["features"])
    anunciado = (resposta.get("metadata") or {}).get("count")
    if anunciado is not None and anunciado != total:
        raise ValueError(f"Metadados informam {anunciado} eventos, mas o arquivo contém {total}.")
    return total


def extrair_ano(landing, fonte, ano):
    endpoint, formato = FONTES[fonte]
    politica = Retry(
        total=4, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504)
    )
    with requests.Session() as sessao:
        sessao.mount("https://", HTTPAdapter(max_retries=politica))
        for mes in range(1, 13):
            arquivo = landing / f"ano={ano}" / f"mes={mes:02d}.geojson"
            if arquivo.is_file():
                total = ler_colecao(arquivo.read_bytes())
                print(f"{ano}-{mes:02d} · {total} eventos no snapshot local")
                continue

            janela = parametros_do_mes(ano, mes, formato)
            consulta = sessao.get(f"{endpoint}/count", params=janela, timeout=(10, 120))
            consulta.raise_for_status()
            meta = consulta.json()
            quantidade = int(meta["count"])
            limite = int(meta.get("maxAllowed", 20_000))
            if quantidade > limite:
                raise ValueError(f"{ano}-{mes:02d}: {quantidade} eventos excedem o limite de {limite}.")

            if quantidade == 0:
                conteudo = b'{"type":"FeatureCollection","features":[]}'
            else:
                dados = sessao.get(f"{endpoint}/query", params=janela, timeout=(10, 120))
                dados.raise_for_status()
                conteudo = dados.content
            total = ler_colecao(conteudo)
            if total != quantidade:
                raise ValueError(f"{ano}-{mes:02d}: /count retornou {quantidade} e /query retornou {total}.")

            arquivo.parent.mkdir(parents=True, exist_ok=True)
            arquivo.write_bytes(conteudo)
            print(f"{ano}-{mes:02d} · {total} eventos baixados")

# COMMAND ----------

dbutils.widgets.dropdown("fonte", "usgs", list(FONTES))
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

fonte = dbutils.widgets.get("fonte")
ano = int(dbutils.widgets.get("ano"))
extrair = dbutils.widgets.get("extrair") == "sim"

if fonte not in FONTES:
    raise ValueError("A fonte deve ser usgs ou emsc.")
if not 1900 <= ano < datetime.now(timezone.utc).year:
    raise ValueError("Escolha um ano já encerrado em UTC.")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze")
for volume in ("landing", "checkpoints"):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.{volume}")

bronze = f"{CATALOGO}.bronze"
landing = Path(f"/Volumes/{CATALOGO}/bronze/landing/terremotos/{fonte}")
checkpoint = f"/Volumes/{CATALOGO}/bronze/checkpoints/terremotos/{fonte}"
destino = f"{bronze}.{fonte}_raw"

if extrair:
    extrair_ano(landing, fonte, ano)

if not any((landing / f"ano={ano}").glob("*.geojson")):
    raise FileNotFoundError(f"Sem arquivos para {fonte} em {ano}. Execute a extração ou carregue o snapshot.")

# COMMAND ----------

schema = f"""
    type STRING,
    ano INT,
    metadata STRUCT<count: BIGINT>,
    features ARRAY<STRUCT<
        id: STRING,
        geometry: STRUCT<coordinates: ARRAY<DOUBLE>>,
        properties: STRUCT<{PROPRIEDADES[fonte]}>
    >>
"""
antes = spark.table(destino).count() if spark.catalog.tableExists(destino) else 0

snapshot = (
    spark.readStream.format("cloudFiles")
    .schema(schema)
    .option("cloudFiles.format", "json")
    .option("cloudFiles.partitionColumns", "ano")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("multiLine", "true")
    .option("pathGlobFilter", "*.geojson")
    .load(str(landing))
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

carga = (
    snapshot.writeStream
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(destino)
)
carga.awaitTermination()

total = spark.table(destino).agg(
    F.count("*").alias("arquivos"), F.sum(F.size("features")).alias("eventos")
).first()
print(f"{destino} · {total.arquivos - antes} arquivos novos · {total.eventos} eventos acumulados")
