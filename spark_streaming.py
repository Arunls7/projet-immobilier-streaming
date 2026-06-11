# Pipeline PySpark Structured Streaming + GraphFrames
# Consomme le flux de data_generator.py, construit un graphe U/S/P incrémental
# et exporte l'état pour le dashboard.
#
# Lancement :
#   spark-submit --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 spark_streaming.py

import json
import os
import shutil

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

import config

try:
    from graphframes import GraphFrame
    HAS_GRAPHFRAMES = True
except Exception:
    HAS_GRAPHFRAMES = False

# Schéma strict : évite l'inférence automatique de Spark (coûteuse sur gros flux)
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
    spark = (
        SparkSession.builder
        .appName("ImmoStreamingGraph")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", config.SHUFFLE_PARTITIONS)
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(os.path.join(config.CHECKPOINT_DIR, "graphframes"))
    return spark


def write_json(path: str, payload):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    os.replace(tmp, path)


EDGES_STATE_PARQUET = os.path.join(config.GRAPH_STATE_DIR, "_edges_state.parquet")


def load_previous_edges(spark) -> DataFrame:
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
    spark = batch_df.sparkSession

    if batch_df.rdd.isEmpty():
        return

    batch_df = batch_df.cache()
    n = batch_df.count()
    print(f"[batch {batch_id}] {n} événements")

    rel_map = F.create_map(
        *sum(([F.lit(k), F.lit(v)] for k, v in config.ACTION_RELATIONSHIP.items()), [])
    )

    # arêtes utilisateur -> bien (pondérées par nb d'interactions)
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

    # arêtes vendeur -> bien (relation fixe)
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

    # fusion avec l'état précédent (graphe incrémental)
    merged = (
        load_previous_edges(spark)
        .unionByName(new_edges)
        .groupBy("src", "dst", "relationship")
        .agg(F.sum("weight").alias("weight"))
    )
    merged.cache()

    tmp_parquet = EDGES_STATE_PARQUET + ".tmp"
    merged.write.mode("overwrite").parquet(tmp_parquet)
    if os.path.exists(EDGES_STATE_PARQUET):
        shutil.rmtree(EDGES_STATE_PARQUET)
    os.rename(tmp_parquet, EDGES_STATE_PARQUET)

    # sommets : on déduit le type depuis le préfixe de l'id
    vtx_from_edges = (
        merged.select(F.col("src").alias("id"))
        .union(merged.select(F.col("dst").alias("id")))
        .distinct()
    )
    vertices = vtx_from_edges.withColumn(
        "type",
        F.when(F.col("id").startswith("usr_"), F.lit("U"))
         .when(F.col("id").startswith("sel_"), F.lit("S"))
         .otherwise(F.lit("P"))
    ).withColumn("label", F.col("id"))

    edges_for_graph = merged.select("src", "dst", "relationship", "weight")
    metrics = compute_graph_metrics(spark, vertices, edges_for_graph, n, batch_id)
    export_graph_state(vertices, edges_for_graph, metrics)

    batch_df.unpersist()
    merged.unpersist()


def compute_graph_metrics(spark, vertices, edges, batch_events, batch_id):
    metrics = {
        "batch_id": batch_id,
        "events_in_batch": batch_events,
        "n_vertices": vertices.count(),
        "n_edges": edges.count(),
        "engine": "graphframes" if HAS_GRAPHFRAMES else "spark-sql",
    }

    rel_counts = {r["relationship"]: int(r["n"])
                  for r in edges.groupBy("relationship")
                  .agg(F.count("*").alias("n")).collect()}
    metrics["relationship_counts"] = rel_counts

    if HAS_GRAPHFRAMES:
        g = GraphFrame(vertices, edges)
        deg = g.degrees
        metrics["top_degree"] = [
            {"id": r["id"], "degree": int(r["degree"])}
            for r in deg.orderBy(F.desc("degree")).limit(10).collect()
        ]
        try:
            cc = g.connectedComponents()
            metrics["n_connected_components"] = cc.select("component").distinct().count()
        except Exception as e:
            metrics["n_connected_components"] = None
            metrics["cc_error"] = str(e)
    else:
        # fallback si GraphFrames non dispo : calcul des degrés en Spark SQL
        out_deg = edges.groupBy(F.col("src").alias("id")).agg(F.count("*").alias("o"))
        in_deg = edges.groupBy(F.col("dst").alias("id")).agg(F.count("*").alias("i"))
        deg = (out_deg.join(in_deg, "id", "full_outer")
               .fillna(0)
               .withColumn("degree", F.col("o") + F.col("i")))
        metrics["top_degree"] = [
            {"id": r["id"], "degree": int(r["degree"])}
            for r in deg.orderBy(F.desc("degree")).limit(10).collect()
        ]
        metrics["n_connected_components"] = None

    return metrics


def export_graph_state(vertices, edges, metrics, max_nodes=120, max_edges=250):
    top_edges = edges.orderBy(F.desc("weight")).limit(max_edges).collect()
    edge_list = [
        {"src": r["src"], "dst": r["dst"], "relationship": r["relationship"], "weight": float(r["weight"])}
        for r in top_edges
    ]
    kept_ids = {e["src"] for e in edge_list} | {e["dst"] for e in edge_list}
    node_list = [
        {"id": r["id"], "type": r["type"], "label": r["label"]}
        for r in vertices.collect() if r["id"] in kept_ids
    ][:max_nodes]

    write_json(config.VERTICES_FILE, node_list)
    write_json(config.EDGES_FILE, edge_list)
    write_json(config.METRICS_FILE, metrics)
    print(f"  graphe exporté : {len(node_list)} noeuds, {len(edge_list)} arêtes")


def main():
    os.makedirs(config.INCOMING_DIR, exist_ok=True)
    os.makedirs(config.GRAPH_STATE_DIR, exist_ok=True)
    spark = build_spark()

    print(f"Pipeline démarré | source={config.INCOMING_DIR}")
    print(f"fenêtre={config.WINDOW_DURATION} slide={config.SLIDE_DURATION} watermark={config.WATERMARK_DELAY}")
    print(f"GraphFrames: {'oui' if HAS_GRAPHFRAMES else 'non (fallback spark sql)'}")

    raw = (
        spark.readStream
        .schema(EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 4)
        .json(config.INCOMING_DIR)
    )

    # agrégation fenêtrée : volumes d'actions par tranche de temps
    # mode "update" = on réémet uniquement les fenêtres modifiées (adapté avec watermark)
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

    agg_query = (
        windowed.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .queryName("agg_actions")
        .start()
    )

    # foreachBatch : GraphFrames ne marche pas sur un flux direct,
    # donc on récupère un DataFrame statique à chaque micro-batch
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
