"""Carga una vez el CSV historico en la tabla Bronze de rankings.

El CSV debe existir en la ruta PATH de Unity Catalog Volume antes de ejecutar
el pipeline. Este archivo y el flujo semanal pertenecen al mismo pipeline SDP.
El flujo historico se repite solamente durante un full refresh.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType, DateType

import uuid


# Bronze conserva los valores originales. Los tipos de fecha y rango se
# normalizaran en Silver, donde tambien se pueden tratar valores no numericos.
CSV_SCHEMA = StructType(
    [
        StructField("date", StringType(), True),
        StructField("weightclass", StringType(), True),
        StructField("fighter", StringType(), True),
        StructField("rank", StringType(), True),
    ]
)
BRONZE_SCHEMA = StructType(
    CSV_SCHEMA.fields
    + [
        StructField("ingestion_timestamp", TimestampType(), True),
        StructField("source_file", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("batch_id", StringType(), True),
        StructField("ingestion_date", DateType(), True)
    ]
)

FILE = "ufc_rankings_history.csv"
CATALOG = spark.conf.get("catalog")
PATH = f"/Volumes/{CATALOG}/{spark.conf.get('landing_schema')}/vol_landing/rankings/all/{FILE}"
TARGET = f"{CATALOG}.{spark.conf.get('bronze_schema')}.b_ufc_rankings"


def _pipeline_batch_id():
    """Genera un ID unico para cada ejecucion del pipeline.

    En Serverless, spark.conf.get() no permite acceder a claves arbitrarias
    como spark.databricks.pipelines.updateId. Se usa un UUID como
    identificador unico de ejecucion.
    """
    return str(uuid.uuid4())


dp.create_streaming_table(
    name=TARGET,
    comment="Historial de rankings UFC cargado desde CSV y JSON semanales.",
    schema=BRONZE_SCHEMA,
    table_properties={"quality": "bronze"},
)


@dp.append_flow(target=TARGET, name="ingest_rankings_history", once=True)
def ingest_rankings_history():
    batch_id = _pipeline_batch_id()
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("enforceSchema", "false")
        .schema(CSV_SCHEMA)
        .load(PATH)
        .select(
            F.col("date"),
            F.col("weightclass"),
            F.col("fighter"),
            F.col("rank"),
            F.current_timestamp().alias("ingestion_timestamp"),
            F.lit(FILE).alias("source_file"),
            F.lit("ufc_rankings").alias("source_system"),
            F.lit(batch_id).alias("batch_id"),
            F.to_date(F.current_timestamp()).alias("ingestion_date")
        )
    )
