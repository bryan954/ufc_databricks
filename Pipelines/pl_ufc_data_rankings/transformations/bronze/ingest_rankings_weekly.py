"""Anade snapshots JSON semanales a la tabla Bronze de rankings.

La ruta predeterminada es una carpeta del Volume para archivos JSON nuevos e
inmutables. Se puede cambiar con `rankings.weekly_json_path` en el pipeline.
El pipeline SDP debe incluir este archivo y `ingest_rankings.py` como fuentes.
SDP administra el checkpoint de Auto Loader.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructField, StructType


TARGET = "ufc_data.bronze.b_ufc_rankings"
DEFAULT_WEEKLY_JSON_PATH = "/Volumes/ufc_data/landing/vol_landing/rankings/week/"

CHAMPION_SCHEMA = StructType([StructField("name", StringType(), True)])
FIGHTER_SCHEMA = StructType(
    [
        StructField("name", StringType(), True),
        StructField("rank", IntegerType(), True),
    ]
)
DIVISION_SCHEMA = StructType(
    [
        StructField("division", StringType(), True),
        StructField("champion", CHAMPION_SCHEMA, True),
        StructField("fighters", ArrayType(FIGHTER_SCHEMA), True),
        StructField("updatedAt", StringType(), True),
    ]
)
WEEKLY_JSON_SCHEMA = StructType(
    [StructField("divisions", ArrayType(DIVISION_SCHEMA), True)]
)


@dp.append_flow(target=TARGET, name="ingest_rankings_weekly")
def ingest_rankings_weekly():
    weekly_path = spark.conf.get("rankings.weekly_json_path", DEFAULT_WEEKLY_JSON_PATH)

    # Cada archivo es un objeto JSON formateado en varias lineas.
    snapshots = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .schema(WEEKLY_JSON_SCHEMA)
        .load(weekly_path)
    )
    divisions = snapshots.select(F.explode("divisions").alias("division"))

    champions = (
        divisions.where(F.col("division.champion.name").isNotNull())
        .select(
            F.col("division.updatedAt").alias("date"),
            F.col("division.division").alias("weightclass"),
            F.col("division.champion.name").alias("fighter"),
            F.lit("0").alias("rank"),
        )
    )
    fighters = (
        divisions.select(
            F.col("division.updatedAt").alias("date"),
            F.col("division.division").alias("weightclass"),
            F.explode("division.fighters").alias("entry"),
        )
        .select(
            "date",
            "weightclass",
            F.col("entry.name").alias("fighter"),
            F.col("entry.rank").cast("string").alias("rank"),
        )
    )

    return champions.unionByName(fighters)
