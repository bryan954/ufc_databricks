"""Construye la fact de rankings y audita los cruces de peleadores en Gold."""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


CATALOG = spark.conf.get("catalog")
GOLD_SCHEMA = spark.conf.get("gold_schema")
SILVER_TABLE = f"{CATALOG}.{spark.conf.get('silver_schema')}.s_rankings_clean"
FIGHTER_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_peleador"
DIVISION_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_division"
FECHA_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.dim_fecha"
FACT_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.fact_ranking"
QUARANTINE_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.ranking_cuarentena"
RESOLVED_VIEW = "v_ranking_con_dimensiones"

# Nombre en rankings, nombre_clave en dim_peleador e ID esperado. Los IDs se
# verifican contra la dimension antes de incorporarlos a la fact.
FIGHTER_ALIASES = (
    ("ariane da silva", "ariane lipski da silva", 243),
    ("antonio carlos junior", "antonio carlos jr.", 229),
    ("rafael feijao", "rafael cavalcante", 2437),
    ("aleksandar rakić", "aleksandar rakic", 73),
    ("georges st. pierre", "georges st-pierre", 1068),
    ("seohee ham", "seo hee ham", 2725),
    ("mirko cro cop", "mirko filipovic", 2192),
    ("melissa dixon", "melissa mullins", 2109),
    ("nina ansaroff", "nina nunes", 2302),
    ("joel alvarez", "joel álvarez", 1464),
    ("farès ziam", "farés ziam", 984),
    ("jan błachowicz", "jan blachowicz", 1304),
    ("lone’er kavanagh", "lone'er kavanagh", 1859),
    ("loopy godinez", "loopy godínez", 1860),
    ("rocco martin", "anthony rocco martin", 215),
    ("tecia torres", "tecia pennington", 2874),
    ("klaudia sygula", "klaudia syguła", 1762),
    ("jéssica andrade", "jessica andrade", 1394),
    ("edgar chairez", "édgar cháirez", 3170),
    ("brianna van buren", "brianna fortino", 395),
    ("adrian yanez", "adrian yañez", 39),
    ("ronaldo souza", "jacare souza", 1232),
    ("muhammad saidov", "muhammad said", 2222),
    ("thiago moises", "thiago moisés", 2895),
    ("michael venom page", "michael page", 2130),
    ("minotauro nogueira", "antonio rodrigo nogueira", 236),
    ("bobby green", "king green", 1758),
    ("costas philippou", "constantinos philippou", 621),
    ("rampage jackson", "quinton jackson", 2431),
    ("abdul rakhman yakhyaev", "abdul-rakhman yakhyaev", 16),
)

ALIAS_MAP = F.create_map(
    *[
        item
        for ranking_name, dimension_name, expected_id in FIGHTER_ALIASES
        for item in (
            F.lit(ranking_name),
            F.struct(
                F.lit(dimension_name).alias("nombre_clave"),
                F.lit(expected_id).cast("bigint").alias("peleador_id_esperado"),
            ),
        )
    ]
)


@dp.temporary_view(name=RESOLVED_VIEW)
def ranking_con_dimensiones():
    """Resuelve las claves de Silver sin asignar IDs por similitud."""
    rankings = spark.read.table(SILVER_TABLE).withColumn(
        "_alias", F.element_at(ALIAS_MAP, F.col("fighter"))
    )
    rankings = rankings.withColumn(
        "_nombre_para_cruce",
        F.coalesce(F.col("_alias.nombre_clave"), F.col("fighter")),
    )

    peleadores = spark.read.table(FIGHTER_TABLE).select(
        F.lower(F.trim("nombre_clave")).alias("_nombre_clave_dimension"),
        F.col("peleador_id").alias("_peleador_id_dimension"),
    )
    divisiones = spark.read.table(DIVISION_TABLE).select(
        F.lower(F.trim("codigo")).alias("_codigo_dimension"),
        F.col("division_id").alias("_division_id_dimension"),
    )
    fechas = spark.read.table(FECHA_TABLE).select(
        F.col("fecha").alias("_fecha_dimension"),
        F.col("fecha_id").alias("_fecha_id_dimension"),
    )

    cruzado = rankings.join(
        peleadores,
        F.col("_nombre_para_cruce") == F.col("_nombre_clave_dimension"),
        "left",
    ).join(
        divisiones,
        F.col("division") == F.col("_codigo_dimension"),
        "left",
    ).join(
        fechas,
        F.col("date") == F.col("_fecha_dimension"),
        "left",
    )
    return cruzado.select(
        "ranking_id",
        "clave_registro",
        "date",
        "fighter",
        "division",
        "rank",
        F.col("_alias.nombre_clave").alias("nombre_corregido"),
        F.col("_alias.peleador_id_esperado").alias("peleador_id_esperado"),
        F.col("_peleador_id_dimension").alias("peleador_id"),
        F.col("_division_id_dimension").alias("division_id"),
        F.col("_fecha_id_dimension").alias("fecha_id"),
    )


@dp.materialized_view(
    name=FACT_TABLE,
    comment="Historial de rankings relacionado con las dimensiones de peleador y division.",
    table_properties={"quality": "gold"},
)
def fact_ranking():
    """Incluye solo relaciones confirmadas con ambas dimensiones y el calendario."""
    resueltos = spark.read.table(RESOLVED_VIEW)
    # fecha_id llega del cruce con dim_fecha: nulo significa que la fecha no
    # existe en el calendario; esa fila va a cuarentena, no a la fact.
    validos = resueltos.where(
        F.col("peleador_id").isNotNull()
        & F.col("division_id").isNotNull()
        & F.col("fecha_id").isNotNull()
        & (
            F.col("peleador_id_esperado").isNull()
            | (F.col("peleador_id") == F.col("peleador_id_esperado"))
        )
    )
    # Numerar despues del filtro evita huecos por filas enviadas a cuarentena.
    # Si cambia el conjunto de filas, los IDs posteriores pueden renumerarse.
    orden = Window.orderBy(
        F.col("date").asc(),
        F.col("peleador_id").asc(),
        F.col("division_id").asc(),
        F.col("clave_registro").asc(),
    )
    numerados = validos.withColumn(
        "ranking_id", F.row_number().over(orden).cast("bigint")
    )
    return numerados.select(
        "ranking_id",
        "clave_registro",
        F.col("date").alias("fecha"),
        "fecha_id",
        "peleador_id",
        "division_id",
        "rank",
    )


@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Alias conocidos y rankings sin correspondencia segura en Gold.",
    table_properties={"quality": "gold"},
)
def ranking_cuarentena():
    """Conserva la incidencia mas reciente por peleador si el nombre difiere."""
    resueltos = spark.read.table(RESOLVED_VIEW)
    sin_peleador = (
        resueltos.where(
            F.col("peleador_id").isNull()
            & F.col("nombre_corregido").isNull()
        )
        .select(F.col("fighter").alias("nombre_ranking"))
        .distinct()
    )
    candidatos = spark.read.table(FIGHTER_TABLE).select(
        F.lower(F.trim("nombre_clave")).alias("nombre_similar_sugerido"),
        F.col("peleador_id").alias("peleador_id_sugerido"),
    )
    orden = Window.partitionBy("nombre_ranking").orderBy(
        F.col("distancia").asc(),
        F.col("nombre_similar_sugerido").asc(),
        F.col("peleador_id_sugerido").asc(),
    )
    sugerencias = (
        sin_peleador.crossJoin(F.broadcast(candidatos))
        .withColumn(
            "distancia",
            F.levenshtein("nombre_ranking", "nombre_similar_sugerido"),
        )
        .withColumn("_orden", F.row_number().over(orden))
        .where(F.col("_orden") == 1)
        .select(
            "nombre_ranking",
            "nombre_similar_sugerido",
            "peleador_id_sugerido",
        )
    )

    incidencias = resueltos.where(
        F.col("nombre_corregido").isNotNull()
        | F.col("peleador_id").isNull()
        | F.col("division_id").isNull()
        | F.col("fecha_id").isNull()
    ).join(
        sugerencias,
        F.col("fighter") == F.col("nombre_ranking"),
        "left",
    )
    nombre_similar = F.coalesce(
        F.col("nombre_corregido"),
        F.when(F.col("peleador_id").isNotNull(), F.col("fighter")),
        F.col("nombre_similar_sugerido"),
    )
    motivo = (
        F.when(F.col("fecha_id").isNull(), "fecha_fuera_de_calendario")
        .when(
            F.col("peleador_id_esperado").isNotNull()
            & (
                F.col("peleador_id").isNull()
                | (F.col("peleador_id") != F.col("peleador_id_esperado"))
            ),
            "alias_no_verificado",
        )
        .when(F.col("division_id").isNull(), "division_sin_id")
        .when(F.col("peleador_id").isNull(), "peleador_sin_id")
        .otherwise("alias_resuelto")
    )
    cuarentena = incidencias.select(
        "ranking_id",
        "clave_registro",
        F.col("date").alias("fecha"),
        "rank",
        F.col("fighter").alias("nombre_ranking"),
        nombre_similar.alias("nombre_similar"),
        F.levenshtein(F.col("fighter"), nombre_similar).alias("distancia_levenshtein"),
        F.coalesce(
            F.col("peleador_id_esperado"),
            F.col("peleador_id_sugerido"),
            F.col("peleador_id"),
        ).alias("peleador_id_sugerido"),
        "peleador_id",
        F.col("division").alias("division_codigo"),
        "division_id",
        motivo.alias("motivo"),
    ).where(
        (F.col("distancia_levenshtein") > 0) | F.col("fecha_id").isNull()
    )

    # Ante varias filas en la misma fecha, la clave estable desempata.
    ultimo_por_peleador = Window.partitionBy("nombre_ranking").orderBy(
        F.col("fecha").desc(), F.col("clave_registro").asc()
    )
    return (
        cuarentena.withColumn(
            "_orden_reciente", F.row_number().over(ultimo_por_peleador)
        )
        .where(F.col("_orden_reciente") == 1)
        .drop("_orden_reciente")
    )
