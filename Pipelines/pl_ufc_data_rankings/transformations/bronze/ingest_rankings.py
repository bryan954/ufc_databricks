"""Ingesta historica de rankings en la capa Bronze de Lakeflow SDP.

El CSV debe existir en la ruta PATH de Unity Catalog Volume antes de ejecutar
el pipeline. El pipeline debe incluir este archivo Python como fuente.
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

@dp.materialized_view(
    name="ufc_data.bronze.b_ufc_rankings",
    comment="Rankings historicos del CSV original en la capa Bronze.",
    schema=RANKINGS_SCHEMA,
)
def ingest_rankings():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(RANKINGS_SCHEMA)
        .load(PATH)
    )
