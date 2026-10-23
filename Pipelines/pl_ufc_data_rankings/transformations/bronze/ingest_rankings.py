"""Ingesta historica de rankings en la capa Bronze de Lakeflow SDP.

Configurar `rankings.historical_csv_path` en la configuracion del pipeline
con la ruta completa del CSV en un Unity Catalog Volume, por ejemplo:
`/Volumes/ufc_data/landing/vol_landing/rankings/historical/rankings.csv`.
El pipeline debe incluir este archivo Python como fuente.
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


@dp.materialized_view(
    name="ufc_data.bronze.b_ufc_rankings",
    comment="Rankings historicos del CSV original en la capa Bronze.",
    schema=RANKINGS_SCHEMA,
)
def ingest_rankings():
    source_path = spark.conf.get("rankings.historical_csv_path")

    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(RANKINGS_SCHEMA)
        .load(source_path)
    )
