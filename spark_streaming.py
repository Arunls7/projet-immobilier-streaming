"""
================================================================================
 PIPELINE PYSPARK STRUCTURED STREAMING + GRAPHFRAMES — Immobilier
================================================================================
Cœur du projet. Consomme le flux infini produit par data_generator.py et :

  1. Lit le flux avec un SCHÉMA STRICT (Schema Enforcement) — pas d'inférence.
  2. Agrège les volumes d'actions (AIME / VOUT / ACHAT) par fenêtres glissantes
     avec WATERMARK pour gérer les retards et nettoyer l'état mémoire.
  3. Construit, à chaque micro-batch (foreachBatch), un GRAPHE DE CONNEXIONS
     incrémental :
        - Sommets (vertices) : Utilisateurs (U), Vendeurs (S), Biens (P)
        - Arêtes (edges)     : U -AIME-> P, U -VEUT_ACHETER-> P,
                               U -ACHAT-> P, S -PROPOSE-> P
     puis calcule des indicateurs via GraphFrames (degrés, PageRank,
     composants connectés).
  4. Matérialise l'état du graphe (vertices.json / edges.json / metrics.json)
     pour le dashboard.

Lancement (voir README pour le détail GraphFrames) :
    spark-submit \
      --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 \
      spark_streaming.py
================================================================================
"""
import json
import os
import shutil

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

import config

# GraphFrames est optionnel : si le package n'est pas disponible, on bascule
# sur un calcul de degrés en Spark pur (le pipeline reste fonctionnel).
try:
    from graphframes import GraphFrame
    HAS_GRAPHFRAMES = True
except Exception:  # ImportError ou JAR absent
    HAS_GRAPHFRAMES = False


# ------------------------------------------------------------------------------
# 1. SCHÉMA STRICT (Schema Enforcement)
#    Défini explicitement -> Spark n'analyse pas les fichiers pour deviner les
#    types (inférence coûteuse) et rejette/met à NULL les champs non conformes.
# ------------------------------------------------------------------------------
EVENT_SCHEMA = StructType([
    StructField("event_id",    StringType(),    True),
    StructField("timestamp",   TimestampType(), True),
    StructField("user_id",     StringType(),    True),
    StructField("user_city",   StringType(),    True),
    StructField("product_id",  StringType(),    True),
    StructField("product_cat", StringType(),    True),
    StructField("seller_id",   StringType(),    True),
    StructField("action_type", StringType(),    True),
    StructField("price",       DoubleType(),    True),
])


def build_spark() -> SparkSession:
    """Point d'entrée unique de l'application, avec configuration optimisée
    de la mémoire et du parallélisme de shuffle."""
    spark = (
        SparkSession.builder
        .appName("ImmoStreamingGraph")
        .master("local[*]")
        # Parallélisme de shuffle adapté au volume (évite 200 partitions vides).
        .config("spark.sql.shuffle.partitions", config.SHUFFLE_PARTITIONS)
        .config("spark.sql.streaming.schemaInference", "false")
        # GraphFrames a besoin d'un répertoire de checkpoint pour certains algos.
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(
        os.path.join(config.CHECKPOINT_DIR, "graphframes")
    )
    return spark


def _atomic_write_json(path: str, payload):
    """Écrit un JSON de façon atomique (le dashboard lit en parallèle)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    os.replace(tmp, path)


# ------------------------------------------------------------------------------
# État cumulatif du graphe entre micro-batches.
#   On conserve les arêtes agrégées (avec un poids = nombre d'interactions)
#   dans un fichier Parquet, fusionné à chaque batch. Le graphe est donc
#   INCRÉMENTAL : il grossit au fil de l'eau.
# ------------------------------------------------------------------------------
EDGES_STATE_PARQUET = os.path.join(config.GRAPH_STATE_DIR, "_edges_state.parquet")


def load_previous_edges(spark) -> DataFrame:
    """Charge les arêtes accumulées lors des batches précédents (ou vide)."""
    if os.path.exists(EDGES_STATE_PARQUET):
        return spark.read.parquet(EDGES_STATE_PARQUET)
    schema = StructType([
        StructField("src", StringType()),
        StructField("dst", StringType()),
        StructField("relationship", StringType()),
        StructField("weight", DoubleType()),
    ])
    return spark.createDataFrame([], schema)


def process_batch(batch_df: DataFrame, batch_id: int):
    """Appelé par foreachBatch pour chaque micro-batch.

    Construit/actualise le graphe de connexions et matérialise son état."""
    spark = batch_df.sparkSession

    if batch_df.rdd.isEmpty():
        print(f"[batch {batch_id}] vide, ignoré.")
        return

    batch_df = batch_df.cache()
    n = batch_df.count()
    print(f"[batch {batch_id}] {n} événements reçus.")

    # --- Arêtes du batch courant ----------------------------------------------
    # 1) Utilisateur -> Bien, typée par l'action (AIME / VEUT_ACHETER / ACHAT).
    rel_map = F.create_map(
        *sum(([F.lit(k), F.lit(v)] for k, v in config.ACTION_RELATIONSHIP.items()), [])
    )
    user_edges = (
        batch_df
        .select(
            F.col("user_id").alias("src"),
            F.col("product_id").alias("dst"),
            rel_map[F.col("action_type")].alias("relationship"),
        )
        .groupBy("src", "dst", "relationship")
        .agg(F.count("*").cast("double").alias("weight"))
    )

    # 2) Vendeur -> Bien : relation structurelle "PROPOSE".
    seller_edges = (
        batch_df
        .select(
            F.col("seller_id").alias("src"),
            F.col("product_id").alias("dst"),
            F.lit("PROPOSE").alias("relationship"),
        )
        .distinct()
        .withColumn("weight", F.lit(1.0))
    )

    new_edges = user_edges.unionByName(seller_edges)

    # --- Fusion avec l'état cumulatif (somme des poids) -----------------------
    merged = (
        load_previous_edges(spark)
        .unionByName(new_edges)
        .groupBy("src", "dst", "relationship")
        .agg(F.sum("weight").alias("weight"))
    )
    merged.cache()

    # Persiste le nouvel état (écriture dans un dossier temporaire puis swap).
    tmp_parquet = EDGES_STATE_PARQUET + ".tmp"
    merged.write.mode("overwrite").parquet(tmp_parquet)
    if os.path.exists(EDGES_STATE_PARQUET):
        shutil.rmtree(EDGES_STATE_PARQUET)
    os.rename(tmp_parquet, EDGES_STATE_PARQUET)

    # --- Sommets (vertices) typés U / S / P -----------------------------------
    users = (batch_df.select(F.col("user_id").alias("id"))
             .withColumn("type", F.lit("U")))
    sellers = (batch_df.select(F.col("seller_id").alias("id"))
               .withColumn("type", F.lit("S")))
    products = (batch_df.select(F.col("product_id").alias("id"),
                                F.col("product_cat"))
                .withColumn("type", F.lit("P")))

    # On rejoue tous les sommets vus jusqu'ici à partir des arêtes cumulées
    # pour rester cohérent avec le graphe complet.
    vtx_from_edges = (
        merged.select(F.col("src").alias("id"))
        .union(merged.select(F.col("dst").alias("id")))
        .distinct()
    )
    # Typage : on déduit le type depuis le préfixe de l'id (usr_/sel_/prod_).
    vertices = vtx_from_edges.withColumn(
        "type",
        F.when(F.col("id").startswith("usr_"), F.lit("U"))
         .when(F.col("id").startswith("sel_"), F.lit("S"))
         .otherwise(F.lit("P"))
    ).withColumn("label", F.col("id"))

    edges_for_graph = merged.select("src", "dst", "relationship", "weight")

    # --- Indicateurs de graphe ------------------------------------------------
    metrics = compute_graph_metrics(spark, vertices, edges_for_graph, n, batch_id)

    # --- Matérialisation pour le dashboard ------------------------------------
    export_graph_state(vertices, edges_for_graph, metrics)

    batch_df.unpersist()
    merged.unpersist()


def compute_graph_metrics(spark, vertices, edges, batch_events, batch_id):
    """Calcule degrés / centralité / composants connectés.

    Utilise GraphFrames si disponible, sinon un calcul de degrés en Spark pur."""
    metrics = {
        "batch_id": batch_id,
        "events_in_batch": batch_events,
        "n_vertices": vertices.count(),
        "n_edges": edges.count(),
        "engine": "graphframes" if HAS_GRAPHFRAMES else "spark-sql-fallback",
    }

    # Répartition par type de relation (volumes d'actions cumulés).
    rel_counts = {r["relationship"]: int(r["n"])
                  for r in edges.groupBy("relationship")
                  .agg(F.count("*").alias("n")).collect()}
    metrics["relationship_counts"] = rel_counts

    if HAS_GRAPHFRAMES:
        g = GraphFrame(vertices, edges)
        # Degré total (centralité de degré) — top sommets les plus connectés.
        deg = g.degrees
        top_degree = [
            {"id": r["id"], "degree": int(r["degree"])}
            for r in deg.orderBy(F.desc("degree")).limit(10).collect()
        ]
        metrics["top_degree"] = top_degree

        # Composants connectés (nécessite le checkpointDir configuré).
        try:
            cc = g.connectedComponents()
            metrics["n_connected_components"] = cc.select("component").distinct().count()
        except Exception as e:
            metrics["n_connected_components"] = None
            metrics["cc_error"] = str(e)
    else:
        # Fallback : degré = nb d'arêtes entrantes + sortantes par sommet.
        out_deg = edges.groupBy(F.col("src").alias("id")).agg(F.count("*").alias("o"))
        in_deg = edges.groupBy(F.col("dst").alias("id")).agg(F.count("*").alias("i"))
        deg = (out_deg.join(in_deg, "id", "full_outer")
               .fillna(0)
               .withColumn("degree", F.col("o") + F.col("i")))
        top_degree = [
            {"id": r["id"], "degree": int(r["degree"])}
            for r in deg.orderBy(F.desc("degree")).limit(10).collect()
        ]
        metrics["top_degree"] = top_degree
        metrics["n_connected_components"] = None

    return metrics


def export_graph_state(vertices, edges, metrics, max_nodes=120, max_edges=250):
    """Exporte un sous-graphe lisible (les plus connectés) en JSON pour le
    dashboard. On limite la taille pour garder l'affichage fluide."""
    # On garde les arêtes de plus fort poids (les interactions les plus denses).
    top_edges = (edges.orderBy(F.desc("weight")).limit(max_edges).collect())
    edge_list = [
        {"src": r["src"], "dst": r["dst"],
         "relationship": r["relationship"], "weight": float(r["weight"])}
        for r in top_edges
    ]
    kept_ids = {e["src"] for e in edge_list} | {e["dst"] for e in edge_list}

    vtx_rows = vertices.collect()
    node_list = [
        {"id": r["id"], "type": r["type"], "label": r["label"]}
        for r in vtx_rows if r["id"] in kept_ids
    ][:max_nodes]

    _atomic_write_json(config.VERTICES_FILE, node_list)
    _atomic_write_json(config.EDGES_FILE, edge_list)
    _atomic_write_json(config.METRICS_FILE, metrics)
    print(f"  -> état exporté : {len(node_list)} sommets, {len(edge_list)} arêtes, "
          f"moteur={metrics['engine']}")


def main():
    os.makedirs(config.INCOMING_DIR, exist_ok=True)
    os.makedirs(config.GRAPH_STATE_DIR, exist_ok=True)
    spark = build_spark()

    print("=" * 70)
    print(" PIPELINE PYSPARK STRUCTURED STREAMING — Immobilier")
    print(f"  Source        : {config.INCOMING_DIR}")
    print(f"  Fenêtre       : {config.WINDOW_DURATION} (slide {config.SLIDE_DURATION})")
    print(f"  Watermark     : {config.WATERMARK_DELAY}")
    print(f"  Trigger       : {config.TRIGGER_INTERVAL}")
    print(f"  GraphFrames   : {'OUI' if HAS_GRAPHFRAMES else 'NON (fallback Spark)'}")
    print("=" * 70)

    # --- 2. Lecture du flux infini (source fichiers, schéma strict) -----------
    raw = (
        spark.readStream
        .schema(EVENT_SCHEMA)               # Schema Enforcement
        .option("maxFilesPerTrigger", 4)    # contrôle du débit par micro-batch
        .json(config.INCOMING_DIR)
    )

    # --- 3. Agrégation fenêtrée avec watermark (volumes d'actions) ------------
    # withWatermark : tolère 2 min de retard, puis nettoie l'état des fenêtres
    # trop anciennes. Fenêtre GLISSANTE de 1 min (pas de 30 s).
    windowed = (
        raw
        .withWatermark("timestamp", config.WATERMARK_DELAY)
        .groupBy(
            F.window("timestamp", config.WINDOW_DURATION, config.SLIDE_DURATION),
            F.col("action_type"),
        )
        .agg(
            F.count("*").alias("nb_actions"),
            F.sum("price").alias("volume_eur"),
        )
    )

    # Sortie console des agrégats fenêtrés (mode "update" : seules les fenêtres
    # mises à jour sont émises -> adapté aux agrégations avec watermark).
    agg_query = (
        windowed.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .queryName("agg_actions_fenetrees")
        .start()
    )

    # --- 4. Construction du graphe via foreachBatch ---------------------------
    # foreachBatch donne accès à un DataFrame statique par micro-batch :
    # indispensable car GraphFrames ne s'applique pas directement à un flux.
    # Mode "append" : on traite les nouvelles lignes brutes du flux.
    graph_query = (
        raw.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", os.path.join(config.CHECKPOINT_DIR, "graph"))
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .queryName("graphe_connexions")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
