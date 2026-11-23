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

### Producteur (`producer/src/producer.py`)
- Toutes les 500 ms, chacun des 10 capteurs publie une mesure par type : 30 messages par tick, soit 60 messages par seconde.
- Les valeurs suivent une marche aléatoire ramenée vers une valeur de base propre à chaque capteur (environ 22 °C, 50 %, 30 Hz). La série reste ainsi réaliste et continue, ce qu'une simple valeur aléatoire ne donnerait pas.
- **Anomalies** : toutes les 20 s (`ANOMALY_EVERY_S`), un couple (capteur, type) tiré au hasard reçoit un pic de ±12 fois le bruit, bien au-delà du seuil de 2σ. La spécification 3.2 demande au moins une anomalie par minute.
- **Fiabilité** : `acks=all` et `enable.idempotence=true`. Après une coupure, librdkafka se reconnecte avec un délai croissant et renvoie les messages restés en tampon sans créer de doublon dans Kafka.

Vérifier la répartition par clé :
```bash
# Une seule partition consommée : on n'y voit que quelques capteurs, toujours les mêmes
docker compose exec service-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic iot.mesures --partition 0 --offset latest --max-messages 10 --property print.key=true
```

### Cas limites (`tests/inject_edge_cases.py`)
```bash
docker compose run --rm service-edge-cases
```
| Catégorie | Contenu | Comportement attendu |
|---|---|---|
| `tardif` | event_time en retard de 5 à 45 s | intégré à sa fenêtre, car le retard reste sous le watermark de 1 min |
| `tres_tardif` | retard de 2 à 3 min | écarté par le watermark |
| `desordonne` | event_time non monotone pour capteur-3 / temperature | chaque mesure rejoint la fenêtre de son event_time |
| `doublon` | même message publié deux fois | neutralisé par l'index unique sur (capteur_id, type, event_time) et par l'upsert |
| `malforme` | champ manquant, valeur non numérique ou nulle, type inconnu, JSON invalide | collection `dlq` |

La trace d'exécution (partition et offset de chaque message) est écrite dans `tests/traces/`.

### Question 1 — Pourquoi publier avec `key=capteur_id` ?
Kafka choisit la partition à partir d'un hachage de la clé (`murmur2(clé) % 6`). **Tous les messages d'un même capteur arrivent donc dans la même partition**, et une partition n'est lue que par une seule instance de traitement, dans l'ordre d'écriture.

Sans clé, le partitionneur répartit les messages sur toutes les partitions (par lots, avec le partitionneur « sticky »). Si deux instances recevaient chacune une partie des messages de `capteur-1` :
- **chacune calculerait un agrégat partiel** pour la même fenêtre `(capteur-1, temperature, 10:00:00–10:00:30)`, par exemple 30 mesures sur 60 ;
- les deux résultats partiels **porteraient la même clé métier**. Avec l'upsert, le dernier arrivé écraserait l'autre et la fenêtre stockée serait fausse (moyenne sur la moitié des points, `nb_mesures` divisé par deux). Sans index unique, on aurait deux documents contradictoires ;
- **on ne peut pas recombiner** proprement les résultats partiels après coup : la moyenne de deux moyennes est fausse si les effectifs diffèrent, et l'écart-type ne se fusionne pas sans les sommes de carrés ;
- **la détection d'anomalies serait faussée**, puisque la fenêtre de référence de chaque instance ne contiendrait qu'une partie des valeurs ;
- **l'ordre des mesures d'un capteur ne serait plus garanti**, car Kafka n'ordonne les messages qu'à l'intérieur d'une partition.

### Question 2 — Temps événementiel, temps d'arrivée, temps de traitement
| Temps | Qui le fixe | Exemple |
|---|---|---|
| **Événementiel** (`event_time`) | le capteur, au moment de la mesure | 10:00:00.000 |
| **D'arrivée dans Kafka** (timestamp du record) | le client producteur à l'envoi (`CreateTime`) ou le broker à l'écriture (`LogAppendTime`) | 10:00:00.020, ou 10:00:40 si le capteur a perdu le réseau et renvoie ses données plus tard |
| **De traitement** | Spark, à l'exécution du micro-batch | 10:00:05, ou 10:12 si le job a été arrêté puis relancé |

**Le fenêtrage doit reposer sur le temps événementiel**, parce que c'est le seul qui décrit le phénomène physique :
- une mesure prise à 10:00:00 doit compter dans la fenêtre de 10:00, quel que soit le moment où elle est transportée ou traitée ;
- avec le temps de traitement, une reprise après panne ou une coupure réseau **déformerait les fenêtres**. Les 10 minutes de messages en attente seraient toutes rangées dans la fenêtre courante : faux pic de `nb_mesures`, moyenne qui mélange des périodes différentes, fausses alertes ;
- le résultat devient **déterministe et rejouable**. Retraiter les mêmes messages donne les mêmes fenêtres, ce qui rend l'upsert idempotent : la clé `fenetre_debut` ne dépend pas du moment du traitement.

La contrepartie : avec le temps événementiel, Spark ne sait jamais avec certitude qu'une fenêtre est complète. Le **watermark** de 1 min fixe ce compromis : on attend les retardataires jusqu'à 1 min après le plus grand `event_time` vu, puis on ferme la fenêtre et on libère son état. Les événements encore plus tardifs sont écartés.

## Partie 3 — Traitement en flux
_À compléter._

## Partie 4 — Orchestration batch
_À compléter._

## Partie 5 — API
_À compléter._
