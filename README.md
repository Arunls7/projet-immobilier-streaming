# 🏠 Plateforme de Streaming Infini — Interactions Immobilières

Projet d'ingénierie Big Data : un flux **infini** d'interactions utilisateurs sur des annonces immobilières (style *LeBonCoin Immo*), traité en temps réel avec **PySpark Structured Streaming**, modélisé en **graphe de connexions** via **GraphFrames**, et visualisé dans un **dashboard dynamique** qui se rafraîchit au fil de l'eau.

## Architecture

```
 ┌──────────────────┐   fichiers JSON   ┌─────────────────────────┐   vertices/edges/   ┌──────────────────┐
 │  data_generator  │ ────────────────▶ │  spark_streaming        │ ── metrics .json ─▶ │  dashboard        │
 │  (producteur)    │   data/incoming/  │  Structured Streaming   │   data/graph_state/ │  (HTTP + vis-net) │
 │  AIME/VOUT/ACHAT │                   │  + GraphFrames          │                     │  auto-refresh 5s  │
 └──────────────────┘                   └─────────────────────────┘                     └──────────────────┘
```

Trois entités forment le graphe : **Utilisateurs (U)**, **Vendeurs (S)**, **Biens immobiliers (P)**.
Les arêtes sont typées et orientées : `U -AIME-> P`, `U -VEUT_ACHETER-> P`, `U -ACHAT-> P`, `S -PROPOSE-> P`.

## Prérequis

- Python 3.9+
- Java 8/11/17 (requis par Spark)
- PySpark 3.5.x (`pip install -r requirements.txt`)

## Installation

```bash
python -m venv .venv && source .venv/bin/activate   # (Windows : .venv\Scripts\activate)
pip install -r requirements.txt
```

## Lancement (3 terminaux)

**Terminal 1 — le générateur de flux :**
```bash
python data_generator.py
```

**Terminal 2 — le pipeline Spark.** GraphFrames est fourni en tant que package Spark (JAR Scala) :
```bash
spark-submit \
  --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 \
  spark_streaming.py
```
> Si vous n'avez pas GraphFrames / pas de réseau, lancez simplement
> `python spark_streaming.py`. Le pipeline détecte l'absence de GraphFrames et
> bascule automatiquement sur un calcul de degrés en **Spark SQL pur** : tout
> reste fonctionnel (seul le PageRank/composants connectés est désactivé).

**Terminal 3 — le dashboard :**
```bash
python dashboard.py
```
Puis ouvrez **http://127.0.0.1:8080**. Le graphe et les KPI se mettent à jour
automatiquement toutes les 5 secondes.

## Fichiers

| Fichier               | Rôle |
|-----------------------|------|
| `config.py`           | Paramètres partagés (chemins, fenêtres, watermark, domaine immobilier) |
| `data_generator.py`   | Simulateur autonome : flux infini d'événements JSON |
| `spark_streaming.py`  | Pipeline Structured Streaming + construction du graphe GraphFrames |
| `dashboard.py`        | Serveur HTTP + visualisation dynamique du graphe |
| `RAPPORT_TECHNIQUE.md`| Rapport : architecture, fenêtrage, watermarking, output modes, métriques |
| `requirements.txt`    | Dépendances Python |

## Schéma d'un événement

```json
{
  "timestamp": "2026-06-10T09:15:30Z",
  "user_id": "usr_0042",
  "user_city": "Lyon",
  "product_id": "prod_0117",
  "product_cat": "Appartement",
  "seller_id": "sel_0008",
  "action_type": "VOUT",
  "price": 312000.00
}
```

## Réinitialiser une exécution

```bash
rm -rf data/
```
(le dossier `data/` est recréé automatiquement au prochain lancement)
