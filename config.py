"""
Configuration partagée du projet (générateur, pipeline Spark, dashboard).
Centralise les chemins et les paramètres pour éviter les valeurs en dur.
"""
import os

# --- Racine du projet ---
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

# Répertoire surveillé par Spark (source de streaming en mode "fichiers").
# Le générateur y dépose des fichiers JSON ; Spark les consomme au fil de l'eau.
INCOMING_DIR = os.path.join(DATA_DIR, "incoming")

# Checkpoint Spark (obligatoire pour Structured Streaming : reprise + état).
CHECKPOINT_DIR = os.path.join(DATA_DIR, "checkpoint")

# État du graphe matérialisé par Spark à chaque micro-batch (lu par le dashboard).
GRAPH_STATE_DIR = os.path.join(DATA_DIR, "graph_state")
VERTICES_FILE = os.path.join(GRAPH_STATE_DIR, "vertices.json")
EDGES_FILE = os.path.join(GRAPH_STATE_DIR, "edges.json")
METRICS_FILE = os.path.join(GRAPH_STATE_DIR, "metrics.json")

# --- Paramètres du flux ---
EVENTS_PER_BATCH = 25          # nombre d'événements par fichier produit
BATCH_INTERVAL_SEC = 2.0       # cadence de production d'un fichier

# --- Paramètres Spark ---
SHUFFLE_PARTITIONS = "8"       # spark.sql.shuffle.partitions (volume modéré -> 8)
WINDOW_DURATION = "1 minute"   # taille de la fenêtre glissante d'agrégation
SLIDE_DURATION = "30 seconds"  # pas de glissement
WATERMARK_DELAY = "2 minutes"  # tolérance aux retards avant nettoyage de l'état
TRIGGER_INTERVAL = "5 seconds" # cadence des micro-batches (= rafraîchissement)

# --- Paramètres du dashboard ---
DASHBOARD_HOST = "127.0.0.1"
DASHBOARD_PORT = 8080
REFRESH_SECONDS = 5            # rafraîchissement automatique de la vue graphe

# --- Domaine métier : immobilier ---
ACTIONS = ["AIME", "VOUT", "ACHAT"]

# Pondération des actions dans le flux : on "aime" beaucoup, on achète peu.
ACTION_WEIGHTS = [0.62, 0.30, 0.08]

# Type d'arête associé à chaque action (relation orientée U -> P).
ACTION_RELATIONSHIP = {
    "AIME": "AIME",
    "VOUT": "VEUT_ACHETER",
    "ACHAT": "ACHAT",
}

# Catégories de biens immobiliers + fourchettes de prix réalistes (en euros).
PROPERTY_CATEGORIES = {
    "Appartement":      (90_000, 650_000),
    "Maison":           (150_000, 950_000),
    "Studio":           (60_000, 220_000),
    "Terrain":          (40_000, 400_000),
    "Local commercial": (120_000, 1_200_000),
    "Parking/Garage":   (10_000, 60_000),
    "Loft":             (200_000, 800_000),
}

CITIES = [
    "Paris", "Lyon", "Marseille", "Toulouse", "Bordeaux",
    "Lille", "Nantes", "Nice", "Strasbourg", "Montpellier",
    "Rennes", "Grenoble",
]
