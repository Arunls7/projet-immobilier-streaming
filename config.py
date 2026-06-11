import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

INCOMING_DIR = os.path.join(DATA_DIR, "incoming")
CHECKPOINT_DIR = os.path.join(DATA_DIR, "checkpoint")

GRAPH_STATE_DIR = os.path.join(DATA_DIR, "graph_state")
VERTICES_FILE = os.path.join(GRAPH_STATE_DIR, "vertices.json")
EDGES_FILE = os.path.join(GRAPH_STATE_DIR, "edges.json")
METRICS_FILE = os.path.join(GRAPH_STATE_DIR, "metrics.json")

EVENTS_PER_BATCH = 25
BATCH_INTERVAL_SEC = 2.0

SHUFFLE_PARTITIONS = "8"
WINDOW_DURATION = "1 minute"
SLIDE_DURATION = "30 seconds"
WATERMARK_DELAY = "2 minutes"
TRIGGER_INTERVAL = "5 seconds"

DASHBOARD_HOST = "127.0.0.1"
DASHBOARD_PORT = 8080
REFRESH_SECONDS = 5

ACTIONS = ["AIME", "VOUT", "ACHAT"]
ACTION_WEIGHTS = [0.62, 0.30, 0.08]

ACTION_RELATIONSHIP = {
    "AIME": "AIME",
    "VOUT": "VEUT_ACHETER",
    "ACHAT": "ACHAT",
}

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
