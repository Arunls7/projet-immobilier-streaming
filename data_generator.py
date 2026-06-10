"""
================================================================================
 GÉNÉRATEUR DE FLUX — Plateforme immobilière (style "LeBonCoin Immo")
================================================================================
Simulateur autonome (producteur) générant un flux INFINI d'événements JSON.
Chaque événement décrit une interaction d'un utilisateur sur une annonce
immobilière : AIME (favori), VOUT (demande de visite / contact agence),
ACHAT (offre acceptée -> vente).

Mode de transport choisi : SOURCE FICHIERS.
  Le générateur écrit périodiquement un fichier .json (un objet par ligne,
  format JSON Lines) dans data/incoming/. Spark Structured Streaming surveille
  ce répertoire et consomme chaque nouveau fichier comme un micro-batch.
  Avantage : robuste, rejouable, sans dépendance à un broker (Kafka) — conforme
  au "dashboard simple" demandé, tout en restant du vrai Structured Streaming.

Lancement :
    python data_generator.py
Arrêt : Ctrl+C
================================================================================
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import config


# ------------------------------------------------------------------------------
# Population simulée : on pré-génère un univers fixe d'entités pour que le
# graphe ait de la "densité" (les mêmes users/biens reviennent), ce qui rend
# les degrés et la centralité intéressants à observer.
# ------------------------------------------------------------------------------
NB_USERS = 120
NB_SELLERS = 25
NB_PRODUCTS = 200

USERS = [f"usr_{i:04d}" for i in range(NB_USERS)]
SELLERS = [f"sel_{i:04d}" for i in range(NB_SELLERS)]


def _build_catalog():
    """Construit un catalogue stable de biens immobiliers.

    Chaque bien est rattaché à un vendeur (agence/particulier), une catégorie,
    une ville et un prix cohérent avec sa catégorie. Renvoie aussi l'ensemble
    des biens "encore en vente" (un ACHAT peut désactiver un bien)."""
    catalog = {}
    for i in range(NB_PRODUCTS):
        category = random.choice(list(config.PROPERTY_CATEGORIES.keys()))
        low, high = config.PROPERTY_CATEGORIES[category]
        price = round(random.uniform(low, high), 2)
        catalog[f"prod_{i:04d}"] = {
            "seller_id": random.choice(SELLERS),
            "product_cat": category,
            "price": price,
            "city": random.choice(config.CITIES),
        }
    return catalog


CATALOG = _build_catalog()
ACTIVE_PRODUCTS = set(CATALOG.keys())  # biens encore disponibles à l'achat


def _weighted_action():
    """Tire une action selon la pondération réaliste (beaucoup d'AIME, peu d'ACHAT)."""
    return random.choices(config.ACTIONS, weights=config.ACTION_WEIGHTS, k=1)[0]


def make_event():
    """Génère un événement unique respectant strictement le schéma du cahier
    des charges : timestamp, user_id, user_city, product_id, product_cat,
    seller_id, action_type, price."""
    # On privilégie les biens encore actifs ; si tout est vendu, on réactive.
    if not ACTIVE_PRODUCTS:
        ACTIVE_PRODUCTS.update(CATALOG.keys())

    product_id = random.choice(tuple(ACTIVE_PRODUCTS))
    info = CATALOG[product_id]
    action = _weighted_action()

    # Un ACHAT ferme le cycle de l'article : on le désactive.
    if action == "ACHAT":
        ACTIVE_PRODUCTS.discard(product_id)

    user_id = random.choice(USERS)

    return {
        "event_id": uuid.uuid4().hex,  # utile pour le debug / dé-duplication
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "user_id": user_id,
        "user_city": random.choice(config.CITIES),
        "product_id": product_id,
        "product_cat": info["product_cat"],
        "seller_id": info["seller_id"],
        "action_type": action,
        "price": info["price"],
    }


def main():
    os.makedirs(config.INCOMING_DIR, exist_ok=True)
    print("=" * 70)
    print(" GÉNÉRATEUR DE FLUX IMMOBILIER — démarrage")
    print(f"  Répertoire de sortie : {config.INCOMING_DIR}")
    print(f"  {config.EVENTS_PER_BATCH} événements / fichier, "
          f"toutes les {config.BATCH_INTERVAL_SEC}s")
    print("  Ctrl+C pour arrêter.")
    print("=" * 70)

    batch_no = 0
    total = 0
    try:
        while True:  # flux infini
            batch_no += 1
            events = [make_event() for _ in range(config.EVENTS_PER_BATCH)]
            total += len(events)

            # Écriture atomique : on écrit dans un fichier temporaire puis on
            # le renomme. Spark ne voit ainsi jamais un fichier à moitié écrit.
            fname = f"events_{int(time.time()*1000)}_{batch_no:06d}.json"
            tmp_path = os.path.join(config.INCOMING_DIR, "." + fname)
            final_path = os.path.join(config.INCOMING_DIR, fname)
            with open(tmp_path, "w", encoding="utf-8") as f:
                for ev in events:
                    f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            os.rename(tmp_path, final_path)

            print(f"[batch {batch_no:>5}] +{len(events)} événements "
                  f"(total={total}, biens actifs={len(ACTIVE_PRODUCTS)})")
            time.sleep(config.BATCH_INTERVAL_SEC)
    except KeyboardInterrupt:
        print(f"\nArrêt du générateur. {total} événements produits "
              f"en {batch_no} batches.")


if __name__ == "__main__":
    main()
