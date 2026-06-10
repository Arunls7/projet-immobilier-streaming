# Rapport Technique

## Plateforme de Streaming Infini d'Interactions Immobilières
### Traitement de flux continus, pipelines PySpark et visualisation dynamique de graphes

---

## 1. Contexte et objectif

Le projet implémente une architecture Big Data capable de traiter un flux **infini** d'interactions utilisateurs sur une plateforme d'annonces immobilières de type *LeBonCoin Immo*. Les utilisateurs réagissent en continu à des biens (appartements, maisons, terrains, locaux commerciaux, etc.) mis en vente par des vendeurs (agences ou particuliers). Ces interactions sont modélisées comme un **graphe de connexions évolutif** reliant trois familles d'entités — Utilisateurs (U), Vendeurs (S) et Biens (P) — rafraîchi de manière incrémentale et visualisé au fil de l'eau.

Le choix du domaine immobilier oriente le modèle de données : les prix s'échelonnent de quelques milliers d'euros (parking) à plus d'un million (local commercial), les catégories correspondent à des types de biens, et l'action `ACHAT` ferme le cycle de vie d'un bien (un logement vendu sort du catalogue), ce qui crée une dynamique réaliste de raréfaction de l'offre.

---

## 2. Architecture logicielle retenue

Le pipeline respecte la topologie imposée par le cahier des charges :

```
Simulateur (flux) → PySpark Structured Streaming → Modèle graphe (GraphFrames) → Dashboard graphique
```

L'application est découpée en trois processus indépendants communiquant par le système de fichiers, ce qui découple producteur, traitement et affichage :

| Composant | Fichier | Responsabilité |
|-----------|---------|----------------|
| Producteur | `data_generator.py` | Génère un flux infini d'événements JSON déposés dans `data/incoming/` |
| Traitement | `spark_streaming.py` | Consomme le flux, agrège par fenêtres, construit le graphe, exporte son état |
| Visualisation | `dashboard.py` | Sert le graphe et les métriques, rafraîchissement automatique |

### 2.1 Choix du transport : source « fichiers »

Plutôt qu'un broker Kafka, le transport repose sur la **source fichiers** de Structured Streaming : le producteur écrit des fichiers *JSON Lines* que Spark consomme à mesure qu'ils apparaissent. Ce choix est motivé par trois raisons : (1) aucune infrastructure externe à déployer, conforme à une démonstration « simple » lançable en local ; (2) il s'agit néanmoins de **vrai** Structured Streaming, avec checkpointing, watermark et reprise sur incident ; (3) le flux est rejouable, ce qui facilite l'évaluation et le débogage.

L'écriture est **atomique** : chaque fichier est d'abord écrit sous un nom temporaire préfixé d'un point (ignoré par Spark) puis renommé. Spark ne voit donc jamais de fichier partiellement écrit.

### 2.2 Échange d'état entre Spark et le dashboard

À chaque micro-batch, le pipeline matérialise l'état du graphe sous forme de trois fichiers JSON (`vertices.json`, `edges.json`, `metrics.json`) écrits de manière atomique (`os.replace`). Le dashboard, un serveur HTTP de la librairie standard, lit ces fichiers à la demande et les renvoie sur `/api/graph`. Ce contrat fichier découple totalement le rythme de Spark et celui de l'affichage.

---

## 3. Concepts PySpark mis en œuvre

### 3.1 SparkSession & configuration

Le point d'entrée unique est une `SparkSession` en mode `local[*]`. Deux réglages clés :

- **`spark.sql.shuffle.partitions = 8`** : la valeur par défaut (200) génère un très grand nombre de partitions vides sur un volume modéré, ce qui pénalise chaque micro-batch par une surcharge d'ordonnancement. La ramener à 8 réduit la latence des agrégations à shuffle.
- **`spark.sql.streaming.schemaInference = false`** : désactive explicitement l'inférence de schéma.
- **Checkpoint dir** défini pour GraphFrames (requis par `connectedComponents`).

### 3.2 Structured Streaming et Schema Enforcement

Le schéma des événements est déclaré **explicitement** via un `StructType` (`EVENT_SCHEMA`) couvrant les huit champs du cahier des charges (`timestamp`, `user_id`, `user_city`, `product_id`, `product_cat`, `seller_id`, `action_type`, `price`), avec typage strict (`TimestampType`, `DoubleType`, `StringType`). Passer ce schéma à `readStream.schema(...)` évite l'inférence — coûteuse car elle nécessiterait de lire un échantillon des fichiers à chaque déclenchement — et garantit que les enregistrements non conformes sont neutralisés plutôt que d'introduire des types imprévus en aval.

L'option `maxFilesPerTrigger = 4` borne le nombre de fichiers ingérés par micro-batch : elle régule le débit et évite qu'un retard d'affichage ne provoque un rattrapage massif déstabilisant.

### 3.3 Fenêtrage (Windowing)

Les volumes d'actions (`AIME`, `VOUT`, `ACHAT`) sont agrégés par **fenêtre glissante** :

```python
F.window("timestamp", "1 minute", "30 seconds")
```

Une fenêtre de **1 minute** glissant tous les **30 secondes** : chaque événement appartient à deux fenêtres successives, ce qui produit une courbe de tendance lissée plutôt qu'un histogramme « en escalier ». C'est le bon compromis pour une plateforme où l'on veut observer une tendance récente d'activité (mises en favori, demandes de visite) sans attendre la clôture d'une fenêtre disjointe. Un fenêtrage *tumbling* (fenêtres disjointes) aurait convenu pour un reporting strictement périodique, mais aurait masqué les évolutions intra-fenêtre.

L'agrégation calcule, par fenêtre et par type d'action, le **nombre d'actions** et le **volume en euros** (`sum(price)`) — pertinent pour suivre la valeur du pipeline commercial immobilier.

### 3.4 Watermarking

```python
.withWatermark("timestamp", "2 minutes")
```

Le watermark fixe à **2 minutes** la tolérance aux événements en retard. Concrètement, Spark suit le timestamp maximal observé et considère qu'au-delà de 2 minutes de retard un événement est trop ancien pour être intégré. Deux bénéfices : (1) les données arrivant légèrement en retard (latence réseau, rejeu d'un fichier) sont tout de même comptabilisées dans la bonne fenêtre ; (2) surtout, le watermark autorise Spark à **nettoyer automatiquement l'état en mémoire** des fenêtres définitivement closes — sans lui, l'état d'un flux infini croîtrait indéfiniment jusqu'à l'épuisement mémoire. Le watermark est donc une **obligation** de viabilité pour un streaming sans fin.

La valeur de 2 minutes est cohérente avec une fenêtre de 1 minute : elle laisse le temps à une fenêtre de recevoir d'éventuels retardataires avant d'être purgée.

### 3.5 Modes de sortie (Output Modes)

Le projet utilise deux requêtes de streaming avec des modes différents, chacun justifié :

- **Agrégation fenêtrée → mode `update`.** Avec un watermark, le mode `update` n'émet que les fenêtres dont le résultat a changé depuis le dernier déclenchement. C'est le mode idéal pour un affichage de tendances : on évite de réémettre toutes les fenêtres (`complete`, coûteux et croissant) tout en restant compatible avec des agrégations à état (`append` n'émettrait une fenêtre qu'à sa clôture définitive, introduisant un délai d'affichage égal au watermark).
- **Construction du graphe → mode `append` via `foreachBatch`.** Le flux brut (non agrégé) est traité ligne à ligne ; `append` convient car aucune ligne déjà émise n'est révisée. `foreachBatch` est indispensable ici : il expose chaque micro-batch comme un **DataFrame statique**, seul moyen d'appliquer GraphFrames (qui ne s'applique pas à un DataFrame de streaming).

### 3.6 Modélisation de graphes (GraphFrames)

À chaque micro-batch, `process_batch` construit :

- **Les arêtes du batch.** Les interactions utilisateur→bien sont typées par l'action (`AIME`, `VEUT_ACHETER`, `ACHAT`) à l'aide d'une *map* Spark, puis agrégées avec un **poids** = nombre d'interactions. Les relations structurelles vendeur→bien (`PROPOSE`) sont ajoutées.
- **L'état cumulatif.** Les arêtes du batch sont fusionnées (`union` + `groupBy` + `sum(weight)`) avec les arêtes des batches précédents, persistées en Parquet. Le graphe est ainsi **incrémental** : il grossit et ses poids s'accumulent au fil de l'eau.
- **Les sommets** sont dérivés des arêtes et typés U/S/P selon le préfixe d'identifiant, avec un `label`.

Sur le `GraphFrame(vertices, edges)` ainsi formé, on calcule :

- **Centralité de degré** (`g.degrees`) → les 10 sommets les plus connectés (biens les plus convoités, utilisateurs les plus actifs, vendeurs au plus large portefeuille).
- **Composants connectés** (`g.connectedComponents`) → nombre de sous-réseaux disjoints, indicateur de la cohésion du marché observé.

Un **mode de repli** est prévu : si le package GraphFrames n'est pas disponible, le pipeline calcule les degrés en Spark SQL pur (jointure `in-degree`/`out-degree`). Le projet reste donc démontrable même sans le JAR Scala.

---

## 4. Le dashboard dynamique

Le dashboard est un serveur HTTP minimal (librairie standard, sans framework) servant une page qui rend le graphe avec **vis-network**. Les sommets sont colorés par type — Utilisateur (bleu), Vendeur (orange), Bien (vert) — et les arêtes portent le type de relation. La page interroge `/api/graph` toutes les **5 secondes** et applique un *diff* (ajout/mise à jour/suppression de nœuds et d'arêtes) plutôt qu'un redessin complet, ce qui préserve la disposition (layout) entre deux rafraîchissements et donne une impression d'évolution continue.

Quatre KPI sont affichés en continu : nombre de sommets, nombre d'arêtes, identifiant du micro-batch courant et nombre de composants connectés, complétés par les volumes par relation et le top des degrés. Pour garder l'affichage fluide, seul un **sous-graphe** (les arêtes de plus fort poids et leurs sommets) est exporté.

---

## 5. Métriques de performance

Le pipeline expose nativement des métriques via la **Spark UI** (http://localhost:4040, onglet *Structured Streaming*) : `inputRowsPerSecond`, `processedRowsPerSecond`, et la **durée de chaque micro-batch** (`batchDuration`). Les indicateurs à surveiller :

- **Latence de traitement** : durée moyenne d'un micro-batch. Doit rester inférieure à l'intervalle de déclenchement (5 s) pour éviter l'accumulation de retard.
- **Débit** : avec ~25 événements toutes les 2 s côté producteur (et `maxFilesPerTrigger = 4`), le pipeline absorbe largement la charge nominale ; le débit utile se mesure en `processedRowsPerSecond`.
- **Taille de l'état** (`stateOperators`) : grâce au watermark, l'état des agrégations fenêtrées reste **borné** dans le temps, ce qui est le critère de viabilité d'un flux infini.

Pour monter en charge : augmenter `EVENTS_PER_BATCH` et réduire `BATCH_INTERVAL_SEC` dans `config.py`, puis observer l'évolution de `batchDuration`. Si la latence dépasse le trigger, on ajuste `maxFilesPerTrigger`, `spark.sql.shuffle.partitions`, ou la mémoire de l'exécuteur.

---

## 6. Limites et pistes d'amélioration

- **Source fichiers vs Kafka** : pour un déploiement réel à très haut débit, Kafka apporterait partitionnement, rétention et tolérance aux pannes supérieurs. L'architecture est prête (il suffit de remplacer la source `readStream`).
- **Persistance du graphe** : l'état cumulatif est conservé en Parquet local ; une base orientée graphe (Neo4j) ou un stockage distribué serait préférable en production.
- **PageRank** : non activé en continu car coûteux à chaque micro-batch ; il pourrait être calculé périodiquement (toutes les N minutes) pour identifier les biens et vendeurs les plus « influents » du réseau.
- **Déduplication** : le champ `event_id` permettrait d'ajouter un `dropDuplicates` avec watermark pour une sémantique *exactly-once* stricte au niveau applicatif.

---

## 7. Conclusion

Le projet démontre une chaîne Big Data complète et cohérente sur le domaine immobilier : un producteur de flux infini, un traitement PySpark Structured Streaming combinant schéma strict, fenêtrage glissant, watermarking et modes de sortie justifiés, une modélisation en graphe de connexions via GraphFrames, et une visualisation dynamique rafraîchie au fil de l'eau. Chaque concept exigé par le cahier des charges est mis en œuvre et expliqué, et l'ensemble reste lançable localement en trois commandes.
