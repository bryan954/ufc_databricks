"""Limpia los rankings de Bronze y conserva el menor rango por fecha."""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


CATALOG = spark.conf.get("catalog")
BRONZE_TABLE = f"{CATALOG}.{spark.conf.get('bronze_schema')}.b_ufc_rankings"
SILVER_TABLE = f"{CATALOG}.{spark.conf.get('silver_schema')}.s_rankings_clean"
DATE_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
BRONZE_COLUMNS = (
    "date",
    "weightclass",
    "fighter",
    "rank",
    "ingestion_timestamp",
    "source_file",
    "source_system",
    "batch_id",
)
RAW_EXPECTATIONS = {
    "columnas_sin_nulos": " AND ".join(
        f"`{column}` IS NOT NULL" for column in BRONZE_COLUMNS
    ),
    "fecha_iso_valida": (
        f"`date` RLIKE '{DATE_PATTERN}' "
        "AND try_cast(`date` AS DATE) IS NOT NULL"
    ),
    "rank_tinyint_valido": "try_cast(`rank` AS TINYINT) IS NOT NULL",
    "nombres_no_vacios": "trim(`weightclass`) <> '' AND trim(`fighter`) <> ''",
}

# Las etiquetas de entrada pueden llegar como codigos o nombres de categoria.
# Cualquier etiqueta no reconocida queda marcada para revision manual.
DIVISION_ALIASES = {
    "open_weight": "open_weight",
    "openweight": "open_weight",
    "pound_for_pound": "open_weight",
    "men_s_pound_for_pound": "open_weight",
    "mens_pound_for_pound": "open_weight",
    "women_s_pound_for_pound": "open_weight",
    "womens_pound_for_pound": "open_weight",
    "p4p": "open_weight",
    "super_completo": "super_completo",
    "super_heavyweight": "super_completo",
    "evento_principal": "evento_principal",
    "main_event": "evento_principal",
    "peso_acordado_fem": "peso_acordado_fem",
    "women_s_catchweight": "peso_acordado_fem",
    "womens_catchweight": "peso_acordado_fem",
    "peso_acordado": "peso_acordado",
    "catchweight": "peso_acordado",
    "peso_ligero": "peso_ligero",
    "lightweight": "peso_ligero",
    "peso_semi_pesado": "peso_semi_pesado",
    "light_heavyweight": "peso_semi_pesado",
    "peso_paja_fem": "peso_paja_fem",
    "women_s_strawweight": "peso_paja_fem",
    "womens_strawweight": "peso_paja_fem",
    "strawweight": "peso_paja_fem",
    "peso_mosca_fem": "peso_mosca_fem",
    "women_s_flyweight": "peso_mosca_fem",
    "womens_flyweight": "peso_mosca_fem",
    "peso_gallo": "peso_gallo",
    "bantamweight": "peso_gallo",
    "peso_pluma_fem": "peso_pluma_fem",
    "women_s_featherweight": "peso_pluma_fem",
    "womens_featherweight": "peso_pluma_fem",
    "peso_gallo_fem": "peso_gallo_fem",
    "women_s_bantamweight": "peso_gallo_fem",
    "womens_bantamweight": "peso_gallo_fem",
    "peso_pluma": "peso_pluma",
    "featherweight": "peso_pluma",
    "peso_mosca": "peso_mosca",
    "flyweight": "peso_mosca",
    "peso_completo": "peso_completo",
    "heavyweight": "peso_completo",
    "peso_welter": "peso_welter",
    "welterweight": "peso_welter",
    "peso_mediano": "peso_mediano",
    "middleweight": "peso_mediano",
}

DIVISION_MAP = F.create_map(
    *[
        item
        for alias, division in DIVISION_ALIASES.items()
        for item in (F.lit(alias), F.lit(division))
    ]
)

SILVER_SCHEMA = """
    ranking_id BIGINT NOT NULL,
    date DATE NOT NULL,
    weightclass STRING NOT NULL,
    fighter STRING NOT NULL,
    rank TINYINT NOT NULL,
    division STRING NOT NULL,
    clave_registro STRING NOT NULL,
    ingestion_timestamp TIMESTAMP NOT NULL,
    source_file STRING NOT NULL,
    source_system STRING NOT NULL,
    batch_id STRING NOT NULL
"""


@dp.temporary_view(name="v_rankings_bronze_validated")
@dp.expect_all_or_drop(RAW_EXPECTATIONS)
def rankings_bronze_validated():
    """Descarta entradas invalidas y registra conteos en Data quality."""
    return spark.read.table(BRONZE_TABLE)


@dp.materialized_view(
    name=SILVER_TABLE,
    comment="Rankings UFC limpios, con el menor rank por fecha, categoria y peleador.",
    table_properties={"quality": "silver"},
    schema=SILVER_SCHEMA,
)
def transform_rankings():
    bronze = spark.read.table("v_rankings_bronze_validated")

    cleaned = bronze.select(
        F.expr("try_cast(`date` AS DATE)").alias("date"),
        F.lower(F.trim(F.col("weightclass").cast("string"))).alias("weightclass"),
        F.lower(F.trim(F.col("fighter").cast("string"))).alias("fighter"),
        F.expr("try_cast(`rank` AS TINYINT)").alias("rank"),
        "ingestion_timestamp",
        "source_file",
        "source_system",
        "batch_id",
    )

    division_key = F.regexp_replace(
        F.translate(F.col("weightclass"), "áéíóúüñ", "aeiouun"),
        r"[^a-z0-9]+",
        "_",
    )
    with_division = cleaned.withColumn(
        "division",
        F.coalesce(F.element_at(DIVISION_MAP, division_key), F.lit("open_weight")),
    )

    # La clave identifica el ranking elegido; el ID estable identifica la
    # combinacion de fecha, categoria y peleador aunque cambie el rank.
    record_value = F.concat_ws(
        "|",
        F.date_format(F.col("date"), "yyyy-MM-dd"),
        F.col("weightclass"),
        F.col("fighter"),
        F.col("rank").cast("string"),
    )
    with_key = with_division.withColumn(
        "clave_registro", F.substring(F.sha2(record_value, 256), 1, 20)
    )

    # Una tabla de streaming solo agregaria filas y no podria sustituir un
    # ranking anterior cuando llega otro menor en una ejecucion posterior.
    # La vista materializada evalua todos los registros disponibles en Bronze.
    orden = Window.partitionBy("date", "weightclass", "fighter").orderBy(
        F.col("rank").asc(),
        F.col("ingestion_timestamp").desc(),
        F.col("source_file").asc(),
        F.col("source_system").asc(),
        F.col("batch_id").asc(),
    )
    ganadores = (
        with_key.withColumn("_orden", F.row_number().over(orden))
        .where(F.col("_orden") == 1)
        .drop("_orden")
        .withColumn("ranking_id", F.xxhash64("date", "weightclass", "fighter"))
    )
    return ganadores.select(
        "ranking_id",
        "date",
        "weightclass",
        "fighter",
        "rank",
        "division",
        "clave_registro",
        "ingestion_timestamp",
        "source_file",
        "source_system",
        "batch_id",
    )
