# Mini-lab

Pipeline complet : NiFi → Kafka → Spark Structured Streaming → (S3/HDFS) + Hive → OpenSearch

![Ansible](https://img.shields.io/badge/Ansible-000000?style=for-the-badge&logo=ansible&logoColor=white)
![PySpark](https://img.shields.io/badge/Apache_Spark-FFFFFF?style=for-the-badge&logo=apachespark&logoColor=#E35A16)
![Terraform](https://img.shields.io/badge/Terraform-7B42BC?style=for-the-badge&logo=terraform&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white)
![YARN](https://img.shields.io/badge/Yarn-2C8EBB?style=for-the-badge&logo=yarn&logoColor=white)

---

**Sommaire**:

1. [Pré-requis](#pré-requis)
2. [Création du projet](#créer-le-projet)

---

## Pré-requis

1. Installer Docker Desktop & modifier les `Settings > Resources` comme suit: 6CPU / 8-12GB RAM
2. Installer VSCode avec l'extension "Docker"
3. Vérifier l'accès à Docker depuis le Terminal: `docker --version && docker compose version`

```
Docker version 24.0.7, build afdd53b
Docker Compose version v2.23.3-desktop.2
```

## Créer le projet

0. Créer en environnement virtuelle pour y embarqué les dépendances

- Créer le dossier "venv": `python3 -m venv venv`
- Activer l'environnement virtuel: `source venv/bin/activate`
- Installer les dépendances: `pip install $PACKAGE`
- Mettre à jour le requirements.txt: `pip freeze > requirements.txt`

1. Créer le dossier "mini-plateforme" avec ses sous dossier (data/indexer/opensearch/spark): `mkdir -p mini-plateforme/{spark,opensearch,indexer,data/lake} && cd mini-plateforme`
2. Créer le fichier `docker-compose.yml` à la racine du projet:

```
services:
  zookeeper:
    image: bitnami/zookeeper:3.9
    environment:
      - ALLOW_ANONYMOUS_LOGIN=yes
    ports:
      - "2181:2181"

  kafka:
    image: bitnami/kafka:3.7
    depends_on:
      - zookeeper
    ports:
      # 9094 = accès depuis ton Mac (localhost)
      - "9094:9094"
    environment:
      - KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181
      - ALLOW_PLAINTEXT_LISTENER=yes

      # Deux listeners : interne (docker network) + externe (ton Mac)
      - KAFKA_CFG_LISTENERS=INTERNAL://:9092,EXTERNAL://:9094
      - KAFKA_CFG_ADVERTISED_LISTENERS=INTERNAL://kafka:9092,EXTERNAL://localhost:9094
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      - KAFKA_CFG_INTER_BROKER_LISTENER_NAME=INTERNAL

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    depends_on:
      - kafka
    ports:
      - "8085:8080"
    environment:
      - KAFKA_CLUSTERS_0_NAME=local
      - KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092

  nifi:
    image: apache/nifi:latest
    ports:
      - "8443:8443"
    environment:
      - NIFI_WEB_HTTPS_PORT=8443
      - SINGLE_USER_CREDENTIALS_USERNAME=admin
      - SINGLE_USER_CREDENTIALS_PASSWORD=adminadminadmin
    volumes:
      - nifi_state:/opt/nifi/nifi-current/state

  spark:
    image: apache/spark:3.5.3-python3
    command: ["sleep", "infinity"]
    volumes:
      - ./spark:/opt/spark-apps
      - ./data:/data

  hive:
    image: apache/hive:4.1.0
    environment:
      - SERVICE_NAME=hiveserver2
    ports:
      - "10000:10000"
      - "10002:10002"
    volumes:
      - ./data:/data

  opensearch:
    image: opensearchproject/opensearch:3.4.0
    environment:
      - discovery.type=single-node
      - DISABLE_SECURITY_PLUGIN=true
      - OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m
    ulimits:
      memlock:
        soft: -1
        hard: -1
    ports:
      - "9200:9200"
      - "9600:9600"
    volumes:
      - opensearch_data:/usr/share/opensearch/data

  opensearch-dashboards:
    image: opensearchproject/opensearch-dashboards:3.4.0
    depends_on:
      - opensearch
    ports:
      - "5601:5601"
    environment:
      - OPENSEARCH_HOSTS=["http://opensearch:9200"]
      - DISABLE_SECURITY_DASHBOARDS_PLUGIN=true

  indexer:
    image: python:3.11-slim
    depends_on:
      - kafka
      - opensearch
    working_dir: /app
    volumes:
      - ./indexer:/app
    command: ["python", "-u", "kafka_to_opensearch.py"]
    environment:
      - KAFKA_BOOTSTRAP=kafka:9092
      - KAFKA_TOPIC=events
      - OPENSEARCH_URL=http://opensearch:9200
      - OPENSEARCH_INDEX=events

volumes:
  nifi_state:
  opensearch_data:
```

_*Détails*_ :

- Double accès pour Kafka: `kafka:9092` (conteneurs) & `localhost:9094`
- Login via variables d'environnement (NiFi)
- `apache/hive` démarre HiveServer2 (métastore embarqué - Hive)
- OpenSearch en mode dev "single node", security off (lab) + heap 512m

3. Démarrer le lab: `docker compose up -d && docker-compose ps``
4. Vérifier les UIs:

- Kafka : `http://localhost:8085`
- NiFi : `http://localhost:8443` (user:admin / pwd:adminadminadmin)
- OpenSearch : `http://localhost:5601`

5. Créer le topic Kafka (via le conteneur kafka): `docker compose exec kafka bash -lc \
'/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic events --partitions 3 --replication-factor 1'` <br>

Puis vérifier: `docker compose exec kafka bash -lc \
'/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic events'
`

6. Construire le flow NiFi (HTTP > Kafka) : créer un endpoint HTTP NiFi

- Aller sur l'UI: `http://localhost:8443`
- Ajouter 2 processors : "HandleHttpRequest" & "HandleHttpResponse" et **les relier**
- Configurer "HandleHttpRequest" avec `Listening Port : 8081`
- Ajouter la publication vers Kafka : ajouter un processor entre les "Handle" (`PublishKafka_2_6`). Soit: `HandleHttpRequest` -> `PublishKafka_2_6` -> `HandleHttpResponse`
- Configurer "PublishKafka_2_6" avec
  - Kafka Borkers: `kafka:9092`
  - Topic Name: `events`
  - Use Transactions: `false` (lab)
  - Message Key Field: vide (lab)
  - Delivery Guarantee: "Best Effort" ou "At Least Once" selon les options
- Démarrer les processors (bonton ▶)
- Tester depuis le Mac en envoyant un JSON: `curl -k -X POST "https://localhost:8443/nifi-api/flow/??"`

7. Spark Structured Streaming (Kafka > Parquet partitionné)

- Crée `spark/kafka_to_parquet.py`:

```
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, LongType

spark = (
    SparkSession.builder
    .appName("kafka-to-parquet")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("ts", LongType(), True),
    StructField("payload", StringType(), True),
])

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "events")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    kafka_df.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
)

# Partition dt à partir du timestamp UNIX (ts)
with_dt = parsed.withColumn("dt", to_date(from_unixtime(col("ts"))))

query = (
    with_dt.writeStream
    .format("parquet")
    .option("path", "/data/lake/events")
    .option("checkpointLocation", "/data/lake/_checkpoints/events")
    .partitionBy("dt")
    .outputMode("append")
    .start()
)

query.awaitTermination()
```

- Lancer le job (en foreground dans un autre terminal):

```
docker compose exec spark bash -lc '
/opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/kafka_to_parquet.py
'
```

- Vérifier que cela écrit correctement: `ls -R data/lake/events | head -n 50`

8. Hive (requêter les Parquet)

- Créé une table externe Hive pointant sur le data lake local: `docker compose exec hive bash -lc 'beeline -u jdbc:hive2://localhost:10000'`
- Puis exécuter:

```
CREATE DATABASE IF NOT EXISTS lab;

DROP TABLE IF EXISTS lab.events;

CREATE EXTERNAL TABLE lab.events (
  event_id STRING,
  user_id  STRING,
  ts       BIGINT,
  payload  STRING
)
PARTITIONED BY (dt DATE)
STORED AS PARQUET
LOCATION 'file:/data/lake/events';

MSCK REPAIR TABLE lab.events;

SELECT dt, count(*) as c
FROM lab.events
GROUP BY dt
ORDER BY dt DESC;
```

- Si des résultats sont présents, cela signifie: Spark → Parquet → Hive ✅.

9. OpenSearch (indexation en temps réel depuis Kafka)
   Pour éviter les galères de connecteur Spark <-> OpenSearch en local, on fait un "indexer" Kafka -> OpenSearch:

- Crée `indexer/requirements.txt`:

```
opensearch-py==2.8.0
kafka-python==2.0.2
```

- Crée `indexer/kafka_to_opensearch.py`:

```
import json
import os
import time
from kafka import KafkaConsumer
from opensearchpy import OpenSearch, helpers

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
OPENSEARCH_URL = os.environ["OPENSEARCH_URL"]
OPENSEARCH_INDEX = os.environ["OPENSEARCH_INDEX"]

client = OpenSearch(OPENSEARCH_URL)

def ensure_index():
    if client.indices.exists(index=OPENSEARCH_INDEX):
        return
    client.indices.create(
        index=OPENSEARCH_INDEX,
        body={
            "settings": {"index": {"number_of_shards": 1, "number_of_replicas": 0}},
            "mappings": {
                "properties": {
                    "event_id": {"type": "keyword"},
                    "user_id": {"type": "keyword"},
                    "ts": {"type": "long"},
                    "payload": {"type": "text"},
                }
            },
        },
    )

def main():
    ensure_index()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    buffer = []
    while True:
        polled_any = False
        for msg in consumer:
            polled_any = True
            doc = msg.value
            buffer.append({
                "_index": OPENSEARCH_INDEX,
                "_id": doc.get("event_id"),
                "_source": doc
            })

            if len(buffer) >= 200:
                helpers.bulk(client, buffer)
                buffer.clear()

        if buffer:
            helpers.bulk(client, buffer)
            buffer.clear()

        if not polled_any:
            time.sleep(0.5)

if __name__ == "__main__":
    main()
```

- Installer les dependances dans le conteneur python en modifiant la section `indexer` dans le `docker-compose.yml`, comme ceci: `command: ["bash", "-lc", "pip install -r requirements.txt && python -u kafka_to_opensearch.py"]`

- Puis relancer l'indexer:

```
docker compose up -d indexer
docker compose logs -f indexer
```

- Tester OpenSearch: `curl "http://localhost:9200/events/_search?pretty"`

10. Tester le pipeline de bout en bout

- Envoyer quelques events (via NiFi ou direct Kafka):

```
docker compose exec kafka bash -lc '
echo "{\"event_id\":\"e1\",\"user_id\":\"u1\",\"ts\":1736200000,\"payload\":\"hello\"}" | \
/opt/bitnami/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic events
'
```

- Vérifier:
  - Spark écrit dans `data/lake/events/dt=...`
  - Hive voit la donnée (`SELECT count(*)`)
  - OpenSearch contient les docs (`/_search`)

11. "Reset" propre (reboot complet): arrêt des services: `deactivate && docker compose down -v` et suppression des volumes & données: `rm -rf data/lake/*`
