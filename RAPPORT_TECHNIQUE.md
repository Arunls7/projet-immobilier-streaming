# Rapport technique

## Plateforme de streaming infini d'interactions immobilières
### Traitement de flux continus, pipelines PySpark et visualisation dynamique de graphes

---

## 1. Contexte et objectif

L'idée du projet est de construire une architecture Big Data qui traite un flux infini d'interactions sur une plateforme d'annonces immobilières, dans l'esprit d'un *LeBonCoin* spécialisé dans l'immo. Des utilisateurs réagissent en continu à des biens (appartements, maisons, terrains, locaux commerciaux...) mis en vente par des vendeurs, qu'il s'agisse d'agences ou de particuliers. On modélise toutes ces interactions comme un graphe de connexions qui évolue dans le temps et relie trois familles d'entités : les Utilisateurs (U), les Vendeurs (S) et les Biens (P). Ce graphe est mis à jour au fur et à mesure de l'arrivée des événements, et visualisé en direct.

Le choix de l'immobilier n'est pas anodin : il donne au modèle de données une dynamique réaliste. Les prix s'étalent de quelques milliers d'euros pour un parking à plus d'un million pour un local commercial, les catégories correspondent à de vrais types de biens, et surtout l'action `ACHAT` ferme le cycle de vie d'un bien : un logement vendu disparaît du catalogue. On obtient ainsi une raréfaction progressive de l'offre, ce qui rend le flux bien plus crédible qu'un simulateur où les mêmes produits resteraient indéfiniment disponibles.

---

## 2. Architecture logicielle

Le pipeline suit la topologie imposée par le cahier des charges :

```
Simulateur (flux) → PySpark Structured Streaming → Modèle graphe (GraphFrames) → Dashboard graphique
```

Concrètement, nous avons découpé l'application en trois processus indépendants qui communiquent uniquement par le système de fichiers. Ce découpage sépare nettement le producteur, le traitement et l'affichage : chacun peut tourner, planter ou être relancé sans entraîner les autres.

| Composant | Fichier | Rôle |
|-----------|---------|------|
| Producteur | `data_generator.py` | Génère un flux infini d'événements JSON déposés dans `data/incoming/` |
| Traitement | `spark_streaming.py` | Consomme le flux, agrège par fenêtres, construit le graphe et exporte son état |
| Visualisation | `dashboard.py` | Sert le graphe et les métriques, avec rafraîchissement automatique |

### 2.1 Le transport : la source « fichiers »

Nous avons écarté un broker type Kafka au profit de la source fichiers de Structured Streaming. Le producteur écrit des fichiers *JSON Lines* que Spark consomme dès qu'ils apparaissent dans le dossier surveillé. Trois raisons à ce choix. D'abord, il n'y a aucune infrastructure externe à installer, ce qui colle à l'esprit d'une démo lançable en local. Ensuite, on reste sur du vrai Structured Streaming, avec checkpointing, watermark et reprise après incident : on ne triche pas sur les concepts. Enfin, le flux est rejouable, ce qui s'avère très pratique pour déboguer ou pour rejouer une démonstration à l'identique.

Un point auquel nous avons fait attention : l'écriture est atomique. Chaque fichier est d'abord écrit sous un nom temporaire commençant par un point (que Spark ignore), puis renommé une fois complet. Spark ne tombe donc jamais sur un fichier à moitié écrit.

### 2.2 L'échange d'état entre Spark et le dashboard

À chaque micro-batch, Spark écrit l'état courant du graphe dans trois fichiers JSON : `vertices.json`, `edges.json` et `metrics.json`. Là encore, l'écriture passe par `os.replace` pour rester atomique. Le dashboard, qui est un simple serveur HTTP construit sur la librairie standard, relit ces fichiers à la demande et les renvoie sur la route `/api/graph`. Ce « contrat fichier » a un effet appréciable : le rythme de Spark et celui de l'affichage deviennent totalement indépendants. Si le dashboard rafraîchit toutes les 5 secondes alors que Spark produit un batch à une autre cadence, aucun des deux n'attend l'autre.

---

## 3. Concepts PySpark mis en œuvre

### 3.1 SparkSession et configuration

Tout part d'une `SparkSession` unique, lancée en mode `local[*]`. Deux réglages méritent qu'on s'y arrête :

- `spark.sql.shuffle.partitions = 8`. La valeur par défaut de Spark est 200, ce qui est largement surdimensionné pour notre volume : on se retrouve avec une foule de partitions vides et une surcharge d'ordonnancement à chaque micro-batch. En descendant à 8, les agrégations avec shuffle deviennent nettement plus rapides.
- `spark.sql.streaming.schemaInference = false`, pour couper explicitement l'inférence de schéma.

On définit aussi un répertoire de checkpoint, dont GraphFrames a besoin pour `connectedComponents`.

### 3.2 Structured Streaming et schéma strict

Nous déclarons le schéma des événements à la main, via un `StructType` (`EVENT_SCHEMA`) qui couvre les huit champs demandés (`timestamp`, `user_id`, `user_city`, `product_id`, `product_cat`, `seller_id`, `action_type`, `price`), avec un typage précis (`TimestampType`, `DoubleType`, `StringType`). Passer ce schéma à `readStream.schema(...)` nous évite l'inférence automatique, qui serait coûteuse puisqu'elle obligerait Spark à relire un échantillon des fichiers à chaque déclenchement. Cela garantit aussi qu'un enregistrement mal formé est neutralisé au lieu de glisser dans le pipeline avec un type inattendu.

L'option `maxFilesPerTrigger = 4` limite le nombre de fichiers avalés à chaque micro-batch. C'est une sécurité : elle régule le débit et empêche qu'un retard d'affichage ne déclenche un rattrapage massif d'un coup, qui viendrait déstabiliser le traitement.

### 3.3 Fenêtrage

On agrège les volumes d'actions (`AIME`, `VOUT`, `ACHAT`) sur une fenêtre glissante :

```python
F.window("timestamp", "1 minute", "30 seconds")
```

Soit une fenêtre d'une minute qui glisse toutes les 30 secondes. Chaque événement tombe donc dans deux fenêtres successives, et on obtient une courbe de tendance lissée plutôt qu'un histogramme en escalier. C'est ce qui convient le mieux ici : sur une plateforme d'annonces, on veut sentir la tendance récente d'activité (mises en favori, demandes de visite) sans attendre qu'une fenêtre se referme. Un fenêtrage *tumbling* (fenêtres disjointes) aurait suffi pour un reporting strictement périodique, mais il aurait gommé ce qui se passe à l'intérieur d'une fenêtre.

Pour chaque fenêtre et chaque type d'action, on calcule le nombre d'actions et le volume en euros (`sum(price)`), une métrique parlante quand on veut suivre la valeur qui transite dans le pipeline commercial.

### 3.4 Watermarking

```python
.withWatermark("timestamp", "2 minutes")
```

Le watermark fixe à 2 minutes la tolérance aux retards. Spark garde en tête le timestamp le plus récent qu'il a vu et considère qu'au-delà de 2 minutes de retard, un événement est trop vieux pour être pris en compte. Ça nous rend deux services. Le premier est assez évident : les événements qui arrivent avec un peu de retard (latence réseau, rejeu d'un fichier) sont quand même rattachés à la bonne fenêtre. Le second compte encore davantage : le watermark autorise Spark à vider automatiquement de la mémoire l'état des fenêtres définitivement closes. Sans lui, l'état d'un flux infini ne ferait que grossir jusqu'à saturer la mémoire. Pour un streaming qui ne s'arrête jamais, ce n'est donc pas une option mais une condition de survie.

On a choisi 2 minutes pour rester cohérent avec la fenêtre d'une minute : ça laisse à chaque fenêtre le temps d'encaisser d'éventuels retardataires avant d'être purgée.

### 3.5 Modes de sortie

Le projet fait tourner deux requêtes de streaming, avec deux modes différents, et chacun se justifie.

Pour l'agrégation fenêtrée, on utilise le mode `update`. Combiné au watermark, il ne réémet que les fenêtres dont le résultat a bougé depuis le dernier déclenchement. C'est exactement ce qu'on veut pour afficher des tendances : on évite de tout réémettre à chaque fois (ce que ferait `complete`, dont le coût ne fait que croître), tout en restant compatible avec des agrégations à état. Le mode `append`, lui, n'émettrait une fenêtre qu'au moment de sa clôture, ce qui introduirait un délai d'affichage égal à la durée du watermark.

Pour la construction du graphe, on passe au contraire en mode `append`, via `foreachBatch`. Ici on traite le flux brut ligne à ligne, sans agrégation, donc aucune ligne déjà émise n'a vocation à être révisée : `append` suffit. Le recours à `foreachBatch` est indispensable, car il expose chaque micro-batch sous la forme d'un DataFrame statique. C'est le seul moyen d'appliquer GraphFrames, qui ne sait pas travailler directement sur un DataFrame de streaming.

### 3.6 Modélisation du graphe avec GraphFrames

À chaque micro-batch, la fonction `process_batch` reconstruit le graphe en plusieurs temps.

Elle commence par les arêtes du batch. Les interactions utilisateur → bien sont typées selon l'action (`AIME`, `VEUT_ACHETER`, `ACHAT`) à l'aide d'une *map* Spark, puis agrégées avec un poids égal au nombre d'interactions. On y ajoute les relations structurelles vendeur → bien (`PROPOSE`).

Vient ensuite l'état cumulatif. Les arêtes du batch courant sont fusionnées avec celles des batches précédents (`union`, puis `groupBy` et `sum(weight)`), le tout persisté en Parquet. Le graphe est donc incrémental : il s'étend et ses poids s'accumulent au fil de l'eau.

Les sommets, enfin, sont déduits des arêtes et étiquetés U, S ou P selon le préfixe de leur identifiant, avec un `label` associé.

Sur le `GraphFrame(vertices, edges)` ainsi obtenu, on calcule deux indicateurs :

- la **centralité de degré** (`g.degrees`), pour faire ressortir les 10 sommets les plus connectés : les biens les plus convoités, les utilisateurs les plus actifs, les vendeurs au portefeuille le plus large ;
- les **composants connectés** (`g.connectedComponents`), dont le nombre donne une idée de la cohésion du marché observé (combien de sous-réseaux disjoints coexistent).

Nous avons aussi prévu un mode de repli. Si le package GraphFrames n'est pas disponible, le pipeline recalcule les degrés en Spark SQL pur, par une jointure entre degré entrant et degré sortant. Le projet reste donc démontrable même sans le JAR Scala de GraphFrames, ce qui nous a évité quelques mauvaises surprises au moment de l'installation.

---

## 4. Le dashboard

Le dashboard est volontairement minimaliste : un serveur HTTP bâti sur la librairie standard, sans framework, qui sert une page rendant le graphe avec **vis-network**. Les sommets sont colorés par type (utilisateur en bleu, vendeur en orange, bien en vert) et les arêtes affichent le type de relation.

La page interroge `/api/graph` toutes les 5 secondes. Plutôt que de tout redessiner, elle applique un *diff* (ajout, mise à jour ou suppression de nœuds et d'arêtes), ce qui conserve la disposition du graphe d'un rafraîchissement à l'autre et donne vraiment l'impression d'une évolution continue, sans le clignotement qu'on aurait avec un redessin complet.

Quatre indicateurs restent affichés en permanence : le nombre de sommets, le nombre d'arêtes, l'identifiant du micro-batch courant et le nombre de composants connectés. S'y ajoutent les volumes par type de relation et le classement des degrés. Pour que l'affichage reste fluide même quand le graphe grossit, on n'exporte qu'un sous-graphe : les arêtes de plus fort poids et les sommets qu'elles relient.

---

## 5. Métriques de performance

Spark expose nativement de quoi suivre les performances via sa **Spark UI** (http://localhost:4040, onglet *Structured Streaming*) : `inputRowsPerSecond`, `processedRowsPerSecond`, et la durée de chaque micro-batch (`batchDuration`). Trois choses méritent d'être surveillées.

La **latence de traitement**, c'est-à-dire la durée moyenne d'un micro-batch, doit rester sous l'intervalle de déclenchement (5 s). Au-delà, le retard s'accumule batch après batch.

Le **débit** se lit sur `processedRowsPerSecond`. Avec environ 25 événements toutes les 2 secondes côté producteur et un `maxFilesPerTrigger` de 4, le pipeline encaisse sans difficulté la charge nominale.

La **taille de l'état** (`stateOperators`) est le vrai juge de paix d'un flux infini. Grâce au watermark, l'état des agrégations fenêtrées reste borné dans le temps au lieu de gonfler indéfiniment, ce qui est précisément la condition pour qu'un traitement sans fin tienne la route.

Pour pousser le système, il suffit d'augmenter `EVENTS_PER_BATCH` et de réduire `BATCH_INTERVAL_SEC` dans `config.py`, puis de regarder comment évolue `batchDuration`. Si la latence finit par dépasser le trigger, on dispose de plusieurs leviers : `maxFilesPerTrigger`, `spark.sql.shuffle.partitions`, ou la mémoire allouée à l'exécuteur.

---

## 6. Limites et pistes d'amélioration

Quelques points resteraient à travailler pour aller vers un usage réel.

La source fichiers nous a bien servi, mais pour un déploiement à très haut débit, Kafka apporterait un meilleur partitionnement, de la rétention et une tolérance aux pannes supérieure. L'architecture est prête pour ce changement : il suffirait de remplacer la source du `readStream`.

La persistance du graphe repose aujourd'hui sur du Parquet local. En production, une base orientée graphe comme Neo4j, ou un stockage distribué, serait plus adaptée.

Le PageRank n'est pas calculé en continu, parce qu'il coûte cher à chaque micro-batch. On pourrait l'exécuter périodiquement (toutes les N minutes) pour repérer les biens et les vendeurs les plus influents du réseau.

Enfin, le champ `event_id` ouvrirait la voie à une déduplication propre : un `dropDuplicates` couplé au watermark donnerait une sémantique *exactly-once* au niveau applicatif.

---

## 7. Conclusion

Au final, le projet couvre toute la chaîne Big Data sur un cas concret, celui de l'immobilier : un producteur qui génère un flux infini, un traitement PySpark Structured Streaming qui combine schéma strict, fenêtrage glissant, watermarking et modes de sortie choisis en connaissance de cause, une modélisation en graphe via GraphFrames, et une visualisation qui se met à jour en direct. Chacun des concepts demandés dans le cahier des charges est présent et expliqué, et l'ensemble se lance localement en trois commandes.
