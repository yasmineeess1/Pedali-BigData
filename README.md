# 🚲 Pedali-BigData

## Plateforme Big Data pour un service de mobilité partagée

Projet réalisé dans le cadre du module **Écosystème Big Data 2** — Année universitaire **2026–2027**.

L'objectif du projet est de mettre en place une plateforme Big Data permettant le **suivi des trajets en temps réel** et l'**analyse du réseau de stations** d'un service fictif de mobilité partagée, **Pedali.ma**.

Le projet s'appuie notamment sur **Apache Kafka, Apache Spark, MinIO, GraphX et GraphFrames**.

---

## 📌 Architecture du projet

L'architecture globale envisagée est la suivante :

```text
Pedali API / PostgreSQL
        │
        ▼
      Kafka
     (trips)
        │
        ▼
Spark Structured Streaming
        │
        ├──────────────► MinIO
        │               Bronze
        │               Silver
        │               Gold
        │
        ▼
GraphX / GraphFrames
        │
        ▼
Analyse du réseau de stations
```

---

# 📚 Partie 1 — Déploiement de l'environnement Big Data

La première partie consiste à déployer l'environnement Big Data à l'aide de **Docker Compose**.

### Composants déployés

| Composant | Version / Configuration |
|---|---|
| Apache Kafka | 3.8.1 |
| Apache Spark | 3.5.10 |
| Spark Master | 1 |
| Spark Workers | 2 |
| MinIO | Object Storage |
| JupyterLab | PySpark |
| Kafka Topic | `trips` — 3 partitions |
| MinIO Bucket | `lake` |

---

## 🐳 Docker Compose

Les services suivants sont déployés avec Docker Compose :

- Kafka
- Spark Master
- Spark Worker 1
- Spark Worker 2
- MinIO
- JupyterLab

Pour démarrer l'environnement :

```bash
docker compose up -d --build
```

Pour vérifier l'état des conteneurs :

```bash
docker compose ps
```

---

## ⚡ Apache Kafka

Un topic Kafka nommé `trips` est créé pour recevoir les événements de trajets.

Configuration :

```text
Topic : trips
Partitions : 3
Replication factor : 1
```

Création du topic :

```bash
docker exec -it pedali-kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic trips \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

Vérification :

```bash
docker exec -it pedali-kafka /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic trips \
  --bootstrap-server localhost:9092
```

---

## 🗄️ MinIO

MinIO est utilisé comme stockage objet pour le Data Lake.

Un bucket nommé :

```text
lake
```

a été créé.

L'interface d'administration MinIO est accessible à :

```text
http://localhost:9001
```

---

## 📓 JupyterLab et PySpark

JupyterLab est utilisé pour développer et exécuter les notebooks PySpark.

Interface :

```text
http://localhost:8888
```

Le notebook de la Partie 1 est disponible dans :

```text
notebooks/partie1_spark.ipynb
```

---

## ⚙️ Connexion au cluster Spark

Le notebook crée une `SparkSession` connectée au Spark Master :

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Pedali-BigData")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "pedali-jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.driver.port", "4040")
    .getOrCreate()
)
```

Les informations vérifiées sont :

```text
Spark version : 3.5.10
Master : spark://spark-master:7077
App name : Pedali-BigData
Default parallelism : 2
```

---

## 🖥️ Interfaces disponibles

| Service | Adresse |
|---|---|
| Spark Master UI | http://localhost:8080 |
| JupyterLab | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |
| Kafka | localhost:9092 |

---

## 🎯 Résultats de la Partie 1

La Partie 1 a permis de :

- déployer l'environnement Big Data avec Docker Compose ;
- démarrer Kafka, Spark, MinIO et JupyterLab ;
- configurer un cluster Spark avec **1 Master et 2 Workers** ;
- créer le topic Kafka `trips` avec **3 partitions** ;
- créer le bucket MinIO `lake` ;
- installer et utiliser PySpark 3.5.10 ;
- connecter JupyterLab au cluster Spark ;
- vérifier le fonctionnement du cluster à travers l'interface Spark Master.

---

# ⚙️ Partie 2 — SparkCore / RDD

Cette partie manipule l'API bas niveau de Spark (**RDD**) sur l'historique des trajets, généré avec `producer.py --mode file --n 50000` puis déposé dans MinIO :

```text
s3a://lake/bronze/history/trips_history.jsonl
```

Le notebook de la Partie 2 est disponible dans :

```text
notebooks/partie2_rdd.ipynb
```

## 📊 Données analysées

| Indicateur | Valeur |
|---|---|
| Événements analysés | **50 000** |
| Trajets terminés (`ENDED`) | **29 674** |

## 🔧 Traitements réalisés

1. Chargement du fichier avec `sc.textFile()` et parsing de chaque ligne avec `json.loads`.
2. Filtrage des trajets terminés avec `filter` (`status == "ENDED"`).
3. Chiffre d'affaires par ville avec `map` + `reduceByKey`.
4. Durée moyenne par ville et par type de véhicule : somme et nombre de trajets calculés en un seul passage avec `reduceByKey`, puis `mapValues`.
5. Top 5 des stations de départ avec `reduceByKey` + `takeOrdered`.
6. Analyse du lineage avec `toDebugString()` et du DAG dans la Spark UI.

## 💰 Chiffre d'affaires par ville

| Ville | Chiffre d'affaires (MAD) |
|---|---:|
| Casablanca | 203 321,83 |
| Marrakech | 204 857,18 |
| Rabat | 200 482,18 |
| Tanger | 204 981,90 |

## ⏱️ Durée moyenne par ville et type de véhicule

| Ville | BIKE | EBIKE | SCOOTER |
|---|---:|---:|---:|
| Casablanca | 31,72 min | 31,22 min | 31,53 min |
| Marrakech | 31,31 min | 31,11 min | 32,24 min |
| Rabat | 30,86 min | 31,52 min | 31,80 min |
| Tanger | 31,34 min | 32,09 min | 31,44 min |

## 🏆 Top 5 des stations de départ

| Rang | Station | Trajets terminés |
|---:|---|---:|
| 1 | S-MAR-003 | 2 519 |
| 2 | S-MAR-002 | 2 501 |
| 3 | S-MAR-001 | 2 444 |
| 4 | S-CAS-001 | 1 526 |
| 5 | S-CAS-010 | 779 |

Ce classement reflète les scénarios injectés par le générateur : la **boucle touristique de Marrakech** (3 stations) et la **station de Casablanca qui se vide** (`S-CAS-001`).

## 🔍 Analyse du DAG et du lineage

- **Transformations (lazy)** : `textFile`, `map`, `filter`, `reduceByKey`, `mapValues`.
- **Actions** : `count`, `take`, `collect`, `takeOrdered`.
- `reduceByKey` provoque un **shuffle** : le lineage affiche un `ShuffledRDD` et le DAG est découpé en **2 stages** (avant et après le shuffle). Une combinaison locale est faite avant le transfert pour limiter les données échangées.
- Le **lineage** permet la tolérance aux pannes : si une partition est perdue, Spark la recalcule en rejouant les transformations depuis le fichier source, sans réplication des données.

> ⚠️ L'historique contient environ 2 % de doublons (même `trip_id`). La Partie 2 travaille sur les données brutes, donc les chiffres ci-dessus les incluent. Le dédoublonnage est traité dans les Parties suivantes.

## 🎯 Résultats de la Partie 2

La Partie 2 a permis de :

- charger et parser 50 000 événements depuis MinIO avec l'API RDD ;
- calculer le chiffre d'affaires, les durées moyennes et le top 5 des stations avec `map` / `reduceByKey` ;
- distinguer transformations et actions, et observer le shuffle dans le lineage et dans la Spark UI.

---

## 📁 Structure du dépôt

```text
Pedali-BigData/
│
├── docker-compose.yml
├── Dockerfile.jupyter
├── .gitignore
│
└── notebooks/
    ├── partie1_spark.ipynb
    └── partie2_rdd.ipynb
```

---

## 👩‍💻 Auteurs

**Yassmine Essaleh**  
**Salwa Errhout**

### Encadrante

**Samia Qanoune**

### Année universitaire

**2026–2027**