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

## 📁 Structure du dépôt

```text
Pedali-BigData/
│
├── docker-compose.yml
├── Dockerfile.jupyter
├── .gitignore
│
└── notebooks/
    └── partie1_spark.ipynb
```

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

## 👩‍💻 Auteurs

**Yassmine Essaleh**  
**Salwa Errhout**

### Encadrante

**Samia Qanoune**

### Année universitaire

**2026–2027**