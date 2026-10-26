"""Carga una vez el CSV historico en la tabla Bronze de rankings.

El CSV debe existir en la ruta PATH de Unity Catalog Volume antes de ejecutar
el pipeline. Este archivo y el flujo semanal pertenecen al mismo pipeline SDP.
El flujo historico se repite solamente durante un full refresh.
"""

from pyspark import pipelines as dp
from pyspark.sql.types import StringType, StructField, StructType


# Bronze conserva los valores originales. Los tipos de fecha y rango se
# normalizaran en Silver, donde tambien se pueden tratar valores no numericos.
RANKINGS_SCHEMA = StructType(
    [
        StructField("date", StringType(), True),
        StructField("weightclass", StringType(), True),
        StructField("fighter", StringType(), True),
        StructField("rank", StringType(), True),
    ]
)

FILE = "ufc_rankings_history.csv"
PATH = f"/Volumes/ufc_data/landing/vol_landing/rankings/all/{FILE}"
TARGET = "ufc_data.bronze.b_ufc_rankings"

dp.create_streaming_table(
    name=TARGET,
    comment="Historial de rankings UFC cargado desde CSV y JSON semanales.",
    schema=RANKINGS_SCHEMA,
    table_properties={"quality": "bronze"},
)


@dp.append_flow(target=TARGET, name="ingest_rankings_history", once=True)
def ingest_rankings_history():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(RANKINGS_SCHEMA)
        .load(PATH)
    )
