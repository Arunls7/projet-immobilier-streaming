# Générateur de flux d'événements — plateforme immobilière style LeBonCoin
# Produit des fichiers JSON dans data/incoming/ que Spark consomme en streaming
# Lancement : python data_generator.py  |  Arrêt : Ctrl+C

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import config

NB_USERS = 120
NB_SELLERS = 25
NB_PRODUCTS = 200

USERS = [f"usr_{i:04d}" for i in range(NB_USERS)]
SELLERS = [f"sel_{i:04d}" for i in range(NB_SELLERS)]


def _build_catalog():
    catalog = {}
    for i in range(NB_PRODUCTS):
        cat = random.choice(list(config.PROPERTY_CATEGORIES.keys()))
        low, high = config.PROPERTY_CATEGORIES[cat]
        catalog[f"prod_{i:04d}"] = {
            "seller_id": random.choice(SELLERS),
            "product_cat": cat,
            "price": round(random.uniform(low, high), 2),
            "city": random.choice(config.CITIES),
        }
    return catalog


CATALOG = _build_catalog()
ACTIVE_PRODUCTS = set(CATALOG.keys())


def make_event():
    if not ACTIVE_PRODUCTS:
        ACTIVE_PRODUCTS.update(CATALOG.keys())

    product_id = random.choice(tuple(ACTIVE_PRODUCTS))
    info = CATALOG[product_id]
    action = random.choices(config.ACTIONS, weights=config.ACTION_WEIGHTS, k=1)[0]

    if action == "ACHAT":
        ACTIVE_PRODUCTS.discard(product_id)

    return {
        "event_id": uuid.uuid4().hex,
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "user_id": random.choice(USERS),
        "user_city": random.choice(config.CITIES),
        "product_id": product_id,
        "product_cat": info["product_cat"],
        "seller_id": info["seller_id"],
        "action_type": action,
        "price": info["price"],
    }


def main():
    os.makedirs(config.INCOMING_DIR, exist_ok=True)
    print(f"Générateur démarré -> {config.INCOMING_DIR}")
    print(f"{config.EVENTS_PER_BATCH} events / fichier, toutes les {config.BATCH_INTERVAL_SEC}s")

    batch_no = 0
    total = 0
    try:
        while True:
            batch_no += 1
            events = [make_event() for _ in range(config.EVENTS_PER_BATCH)]
            total += len(events)

            fname = f"events_{int(time.time()*1000)}_{batch_no:06d}.json"
            tmp_path = os.path.join(config.INCOMING_DIR, "." + fname)
            final_path = os.path.join(config.INCOMING_DIR, fname)
            with open(tmp_path, "w", encoding="utf-8") as f:
                for ev in events:
                    f.write(json.dumps(ev) + "\n")
            os.rename(tmp_path, final_path)

            print(f"batch {batch_no} | +{len(events)} events | total={total} | actifs={len(ACTIVE_PRODUCTS)}")
            time.sleep(config.BATCH_INTERVAL_SEC)
    except KeyboardInterrupt:
        print(f"\nArrêt. {total} événements produits en {batch_no} batches.")


if __name__ == "__main__":
    main()
