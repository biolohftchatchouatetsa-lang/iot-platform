# Plateforme de supervision IoT en temps réel

Pipeline Kafka → Spark Structured Streaming → MongoDB, avec une consolidation batch quotidienne orchestrée par Airflow et une API REST de consultation.

## Lancement

```bash
git clone <url-du-depot> iot-platform && cd iot-platform
cp .env.example .env
docker compose up --build -d
docker compose ps        # tous les services "healthy", service-kafka-init en "exited (0)"
```

| Service | URL / accès |
|---|---|
| API REST | http://localhost:3001 (doc Swagger : http://localhost:3001/docs) |
| Airflow | http://localhost:8080 (identifiants dans `.env`) |
| MongoDB | `mongodb://localhost:27017/iot` |
| Kafka (depuis l'hôte) | `localhost:29092` |

Vérifications rapides :

```bash
# Topic créé avec 6 partitions
docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures
# Aucun service applicatif en root
for s in producer spark airflow api; do docker compose exec service-$s whoami; done
```

## Architecture

```
service-producer ──► service-kafka ──► service-spark ──► service-db ◄── service-airflow
 10 capteurs × 3      iot.mesures        fenêtres 30 s/10 s   MongoDB 7       DAG quotidien 02:00
 clé = capteur_id     6 partitions       watermark 1 min      agrégats,       → Parquet (data-lake)
                                          checkpoint           alertes, dlq
                                                                   ▲
                                                             service-api (3001)
```

Services complémentaires :
- `service-kafka-init` : conteneur ponctuel qui crée `iot.mesures` avec 6 partitions puis s'arrête. La création automatique de topics est désactivée sur le broker : sans cela, le premier message du producteur créerait le topic avec une seule partition et casserait le parallélisme.
- `mongo-init/01-indexes.js` : crée les index (dont l'index unique des agrégats) au premier démarrage de MongoDB.

## Note de décision d'architecture (ADR)

### ADR-01 — Kafka en mode KRaft, sans ZooKeeper
- **Contexte** : un seul broker en local, l'image `cp-kafka:7.6.0` supporte KRaft en production.
- **Décision** : un nœud unique qui joue à la fois broker et contrôleur (`KAFKA_PROCESS_ROLES=broker,controller`).
- **Conséquences** : un conteneur de moins, un démarrage plus rapide. ZooKeeper est déprécié depuis Kafka 3.5 et supprimé en 4.0. La contrepartie est l'absence de haute disponibilité (facteur de réplication 1), acceptable pour un environnement de démonstration.

### ADR-02 — Création explicite du topic par un conteneur d'initialisation
- **Décision** : `service-kafka-init` crée le topic, et le producteur et Spark attendent `service_completed_successfully`.
- **Alternative écartée** : créer le topic depuis le producteur (AdminClient). Cela mêle infrastructure et code métier, et Spark pourrait démarrer avant que le topic existe.

### ADR-03 — Airflow en conteneur unique (SQLite + SequentialExecutor)
- **Décision** : le scheduler et le webserver tournent dans le même conteneur, avec une base de métadonnées SQLite sur un volume.
- **Conséquences** : on reste à six services comme demandé. Les tâches s'exécutent l'une après l'autre, ce qui suffit pour un DAG de quatre tâches chaînées et un backfill de trois jours. En production, il faudrait PostgreSQL avec LocalExecutor ou CeleryExecutor.

### ADR-04 — Image Spark `apache/spark:3.5.3-…-python3`
- **Décision** : l'image `apache/spark-py` citée dans le sujet est dépréciée. Les images `apache/spark` suffixées `python3` contiennent PySpark et fournissent l'utilisateur non privilégié `spark` (uid 185).
- **Connecteur Kafka** : les JAR sont téléchargés au build, pas au démarrage avec `--packages`. Le conteneur démarre ainsi sans accès Internet et toujours avec les mêmes versions.

## Partie 1 — Conteneurisation

### Utilisateurs non-root
| Service | Utilisateur | Comment |
|---|---|---|
| producer | `app` (uid 1000) | `useradd` + `USER app` |
| spark | `spark` (uid 185) | fourni par l'image officielle |
| airflow | `airflow` | fourni par l'image, on ne repasse jamais en root |
| api | `app` (uid 1000) | `useradd` + `USER app` |

Les volumes nommés (`/checkpoints`, data lake) sont créés et attribués à l'utilisateur applicatif dans le Dockerfile. À sa création, un volume nommé vide reprend le propriétaire du répertoire de l'image, ce qui permet d'y écrire sans être root.

### Cache de build (API et producteur)
`requirements.txt` est copié et installé **avant** le code source. Docker reconstruit une couche, et toutes les suivantes, dès qu'un fichier copié change. Modifier `src/` ne relance donc pas le `pip install`.

### Pourquoi ces volumes ?
- **`spark-checkpoints:/checkpoints`** : le checkpoint contient les offsets Kafka déjà traités et l'état des fenêtres en cours d'agrégation. Sans volume persistant, un `docker kill` suivi d'un redémarrage, ou une recréation du conteneur, ferait repartir le job de zéro : messages relus ou perdus, fenêtres incomplètes.
- **`mongo-data:/data/db`** : les données MongoDB (mesures, agrégats, alertes, consolidations) doivent survivre à la suppression du conteneur (`docker compose down`, mise à jour de l'image). Sans volume, elles disparaissent avec la couche d'écriture du conteneur.

### `depends_on: condition: service_healthy` et stratégie de reconnexion
Un `depends_on` simple attend seulement que le conteneur **démarre**. Or Kafka met plusieurs secondes à élire son contrôleur et à accepter des connexions, et MongoDB doit initialiser son moteur de stockage. Avec `service_healthy`, Docker attend que le healthcheck réussisse : `kafka-topics --list` répond, ou `mongosh ping` répond.

- **service-producer** : sans cette condition, le premier `send()` échouerait parce que le broker n'est pas joignable, ou le producteur écrirait dans un topic inexistant.
- **service-spark** : le job lit les métadonnées du topic (les partitions) au démarrage de la requête de streaming, et il échoue immédiatement si Kafka ou MongoDB ne répondent pas. Il attend aussi `service-kafka-init`, pour que le topic existe avec ses 6 partitions.

**Le healthcheck ne protège que le démarrage.** Si le réseau coupe en cours d'exécution :

| Composant | Stratégie |
|---|---|
| Producteur (confluent-kafka) | Reconnexion automatique de librdkafka (`reconnect.backoff.ms` / `reconnect.backoff.max.ms`, backoff exponentiel). Les messages restent dans un tampon local et sont renvoyés (`message.timeout.ms`), avec `acks=all` et `enable.idempotence=true` pour éviter les doublons dus aux renvois. Un callback de livraison journalise les échecs définitifs. |
| Spark → Kafka | Le consommateur Kafka retente lui-même la connexion. Si la requête finit par échouer, le processus s'arrête, `restart: unless-stopped` le relance, et le checkpoint le fait repartir au dernier micro-batch validé. |
| Spark / Airflow / API → MongoDB | pymongo gère un pool de connexions avec reconnexion automatique, `retryWrites=true` (une écriture est rejouée une fois si la connexion tombe) et `serverSelectionTimeoutMS`. Les écritures sont des upserts idempotents, donc rejouer un micro-batch ne crée aucun doublon. Les tâches Airflow ont en plus `retries=2` avec un backoff exponentiel. |

## Partie 2 — Ingestion Kafka
_À compléter._

## Partie 3 — Traitement en flux
_À compléter._

## Partie 4 — Orchestration batch
_À compléter._

## Partie 5 — API
_À compléter._
