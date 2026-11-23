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
- Les index MongoDB sont créés par le job Spark à son démarrage (`creer_index`, idempotent). Ils existent donc toujours, même après un `docker compose down -v`.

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
- Chaque valeur combine une base propre au capteur (environ 22 °C, 50 %, 30 Hz), un cycle de régulation de 10 s et un petit bruit borné.
- **Pourquoi pas un bruit gaussien ?** Avec la règle |v − moyenne| > 2σ, une loi normale place environ **4,6 % des valeurs normales** au-delà du seuil. Le premier test du job Spark l'a confirmé : des dizaines de fausses alertes par minute, jamais résolues. Le signal choisi ne s'écarte jamais de plus d'environ 1,7σ de sa moyenne. Seuls les vrais pics déclenchent une alerte.
- **Anomalies** : toutes les 20 s (`ANOMALY_EVERY_S`), un couple (capteur, type) tiré au hasard reçoit un pic de ±4 fois l'amplitude du cycle, soit environ 5,6σ. La spécification 3.2 demande au moins une anomalie par minute.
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

### Architecture du job (`spark/jobs/streaming.py`)
Deux requêtes de streaming lisent le même flux Kafka, chacune avec son propre checkpoint :

| Requête | État | Rôle |
|---|---|---|
| `brut` | aucun | validation, envoi des messages malformés en DLQ, écriture des mesures brutes, détection d'anomalies |
| `agregats` | oui (fenêtres) | watermark 1 min, dédoublonnage, fenêtres 30 s / pas 10 s par (capteur_id, type), mode **append** |

Points clés :
- **Validation** : les champs JSON sont lus en texte puis convertis explicitement. Un message invalide ne fait jamais planter le job : il part dans `dlq` avec le message brut, la raison (`json_invalide`, `champ_manquant:…`, `valeur_non_numerique`, `type_inconnu`…) et un horodatage `recu_le`.
- **Agrégation par couple (capteur_id, type)** : moyenne, min, max, écart-type, nombre de mesures. Mélanger des °C, des % et des Hz n'aurait aucun sens physique.
- **Mode append** : une fenêtre n'est écrite qu'une fois close par le watermark (fin de fenêtre + 1 min). Ses valeurs sont donc **définitives**, et c'est elle qui sert de « fenêtre précédente complète » pour la détection. La contrepartie : un agrégat apparaît environ 1 min 30 après le début de sa fenêtre.
- **Doublons stricts** : `dropDuplicatesWithinWatermark(capteur_id, type, event_time)` les élimine **avant** le calcul. Sans cela, un message publié deux fois compterait double dans la moyenne, et l'upsert ne corrige pas cette erreur, puisque l'agrégat lui-même serait faux.

### 3.2 — Détection d'anomalies
Pour chaque mesure valide v, la **référence** est la dernière fenêtre **complète** qui se termine avant la mesure. La valeur testée n'en fait donc pas partie et n'influence pas son propre seuil.

Une fenêtre est **complète** si elle remplit deux conditions :
1. elle est **finalisée** : le watermark l'a close, ses valeurs ne bougeront plus ;
2. elle est **couverte** : entre sa première et sa dernière mesure, il s'écoule au moins 80 % de sa durée (`couverture_s ≥ 24 s`).

La seconde condition vient du premier test réel. Au démarrage du flux, les premières fenêtres s'ouvrent avant l'arrivée des données et ne contiennent que quelques secondes de mesures, donc un petit morceau du cycle. Leur écart-type est très sous-estimé (0,09 au lieu d'environ 0,36), et **toutes** les valeurs suivantes dépassaient le seuil : plus de 200 fausses alertes en 10 secondes. Le minimum de 5 observations prévu par la spécification ne suffit pas à écarter ces fenêtres, puisqu'elles en contiennent souvent plus de 5. La même situation se reproduit après une coupure du producteur.
- Moins de 5 observations dans la référence : pas de détection.
- Écart-type de référence nul (signal constant) : pas d'alerte.
- |v − moyenne| > 2 × écart-type : un document est créé dans `alertes`, avec la valeur, la référence utilisée, le z-score et `statut: "active"`.
- **Résolution** : quand une fenêtre complète postérieure à l'alerte ne contient aucune valeur hors seuil pour le même couple, toutes les alertes actives de ce couple passent à `resolue`, avec `resolue_le` et `resolue_par_fenetre`.
- L'écriture des alertes est idempotente : clé unique (capteur_id, type, event_time) et `$setOnInsert`. Rejouer un micro-batch ne recrée pas une alerte déjà résolue.

### 3.3 — Garanties de traitement
| Mécanisme | Mise en œuvre |
|---|---|
| Sink idempotent | `UpdateOne(..., upsert=True)` sur la clé métier (capteur_id, type, fenetre_debut) |
| Index unique | `uniq_capteur_type_fenetre` sur `agregats` (+ `uniq_mesure`, `uniq_alerte`, `uniq_dlq_message`) |
| DLQ | collection `dlq`, clé unique (partition, offset) : un message rejeté et rejoué n'y figure qu'une fois |
| Checkpoint | `/checkpoints/instance-<i>-sur-<N>/{brut,agregats}` sur le volume `spark-checkpoints` |

**Sémantique obtenue : effectively-once.** Spark enregistre dans le checkpoint les offsets d'un micro-batch **avant** de le traiter, et marque le batch comme terminé **après** l'écriture. Si le conteneur est tué entre les deux, le batch est rejoué au redémarrage (at-least-once). Comme toutes les écritures sont des upserts sur une clé métier, ce rejeu produit exactement le même état. L'état des fenêtres en cours est lui aussi restauré depuis le checkpoint, donc aucune fenêtre n'est perdue ni comptée deux fois.

### Démonstration (soutenance)
```powershell
# État initial
docker compose cp tests/verifier.js service-db:/tmp/verifier.js; docker compose exec service-db mongosh iot --quiet /tmp/verifier.js

# (1) Arrêt brutal pendant l'ingestion (le producteur continue d'envoyer)
docker kill iot-platform-service-spark-1
# ... attendre 30 s ...

# (2) Reprise : le job repart du checkpoint et rattrape les messages accumulés
docker compose up -d service-spark
docker compose logs -f service-spark      # "batch brut N" reprend au numéro suivant

# (3) Après environ 2 min : toujours 0 doublon et 0 trou dans les fenêtres, 60 mesures par fenêtre
docker compose cp tests/verifier.js service-db:/tmp/verifier.js; docker compose exec service-db mongosh iot --quiet /tmp/verifier.js

# (4) Messages malformés injectés -> collection dlq
docker compose run --rm service-edge-cases
docker compose cp tests/verifier.js service-db:/tmp/verifier.js; docker compose exec service-db mongosh iot --quiet /tmp/verifier.js
```

### 3.4 — Passage à l'échelle
```powershell
$env:SPARK_INSTANCES=2; docker compose up -d --scale service-spark=2
# retour à une instance :
Remove-Item Env:SPARK_INSTANCES; docker compose up -d --scale service-spark=1
```

**Point important : Spark n'utilise pas les consumer groups Kafka.** Avec l'option `subscribe`, chaque requête Spark lit **toutes** les partitions et gère elle-même ses offsets dans son checkpoint. Deux conteneurs lanceraient donc deux fois le même traitement, sans aucun partage. Ils écriraient en plus dans le même répertoire de checkpoint, ce qui le corromprait.

Pour un vrai partage du travail, le job utilise l'option **`assign`** :
- chaque conteneur retrouve son numéro (`…-service-spark-1`, `-2`) par une résolution DNS inverse de sa propre IP sur le réseau Docker ;
- avec `SPARK_INSTANCES=N`, l'instance i lit les partitions p telles que `p % N == i − 1`. Avec 2 instances : `[0, 2, 4]` et `[1, 3, 5]` ;
- chaque instance a son propre checkpoint `instance-<i>-sur-<N>`. Comme changer N change la répartition, un nouveau N démarre de nouveaux checkpoints depuis `earliest`. Les messages encore présents dans Kafka sont alors retraités, sans effet sur le résultat puisque les upserts sont idempotents.

**Pourquoi le partitionnement par `capteur_id` rend ce scaling sûr :** la clé envoie toutes les mesures d'un capteur dans une seule partition, donc vers **une seule instance**. Chaque fenêtre (capteur, type) est calculée en entier par un seul processus, à partir de toutes ses mesures et dans l'ordre. Les deux instances écrivent sur des clés métier disjointes et ne se gênent jamais. La détection d'anomalies lit et écrit aussi uniquement des couples qui appartiennent à l'instance.

**Avec un topic à clé aléatoire**, les mesures d'un capteur seraient dispersées sur les 6 partitions, donc sur les deux instances. Chaque instance produirait pour la même fenêtre un agrégat **partiel**, par exemple 30 mesures sur 60. Les deux upserts sur la même clé s'écraseraient, et le dernier écrit l'emporterait : moyenne, min et max calculés sur la moitié des points, `nb_mesures` divisé par deux. On ne peut pas recombiner proprement ces résultats après coup, en particulier l'écart-type. Les watermarks des deux instances progresseraient aussi indépendamment, si bien qu'un même événement tardif serait accepté par l'une et rejeté par l'autre.

**Limites assumées :** les micro-batchs sont rapatriés sur le driver (`collect`) avant l'écriture MongoDB, ce qui convient à 60 messages/s mais pas à des millions. Au-delà, il faudrait écrire depuis les exécuteurs (`foreachPartition`) ou passer par le connecteur MongoDB Spark.

## Partie 4 — Orchestration batch

### DAG `iot_consolidation_quotidienne` (`airflow/dags/consolidation.py`)
Planifié à **02:00 UTC** chaque jour : `extract >> quality_check >> consolidate >> export_parquet`.

| Tâche | Ce qu'elle fait | En cas d'échec |
|---|---|---|
| `extract` | lit les mesures de la journée dans `mesures` et les écrit, par lots de 100 000, dans un Parquet de travail (`data-lake/staging/`) | `AirflowException` si aucune mesure (retry possible : les données peuvent arriver en retard) |
| `quality_check` | volume ≥ 1 000, valeurs dans les bornes physiques, taux de DLQ < 2 % | `AirflowFailException` **sans retry**, avec un message qui liste chaque contrôle KO, car relancer ne corrigerait pas les données |
| `consolidate` | moyenne, min, max, écart-type (d'échantillon, comme Spark), nb de mesures et d'alertes par (capteur_id, type), puis upsert dans `consolidations_quotidiennes` sur (date, capteur_id, type) | idempotent |
| `export_parquet` | `data-lake/consolidations/date=YYYY-MM-DD/consolidation.parquet`, écrit dans un fichier temporaire puis renommé | échec si l'écriture est impossible |

- **Bornes de la journée** : elles viennent de la *logical date* et jamais de `datetime.now()`. Le run dont la logical date est `2026-11-22T02:00` traite le 22 novembre de 00:00 à 24:00 UTC. Il s'exécute le 23 à 02:00, ce qui laisse 2 h aux événements en retard pour arriver. Un retry ou un backfill retraite toujours la même journée.
- **Retries** : `retries=2`, `retry_delay=30 s`, `retry_exponential_backoff=True` (30 s puis environ 60 s), plafonné à 10 min.
- **Alerte** : `on_failure_callback` n'est appelé qu'après l'échec **définitif**, retries épuisés. Il ajoute une ligne dans `/opt/airflow/logs/alertes_airflow.log` (tâche, jour, numéro d'essai, erreur, lien vers le log).
- **Catchup** : `catchup=False`. Avec `True` et une `start_date` passée, le premier déploiement lancerait d'office un run pour chaque jour écoulé. Le rattrapage reste possible, mais il est **explicite**, avec `airflow dags backfill`. Attention : même avec `catchup=False`, Airflow lance tout de suite le **dernier** intervalle échu dès qu'il découvre le DAG. Lors du premier test, ce run a démarré pendant que les données historiques étaient encore en cours d'insertion. Le `--reset-dagruns` du backfill le refait proprement.
- **Idempotence de bout en bout** : chaque tâche écrase ce qu'elle produit, et rien de ce qui est écrit ne dépend de l'heure d'exécution (pas de `maj_le` dans les consolidations, chemin Parquet fixe, lignes triées). Rejouer une journée donne **les mêmes documents et le même fichier, octet pour octet**. Le fichier est horodaté par sa partition `date=`.
- **Dépendances** : déclarées uniquement avec `>>`.

### Démonstration du backfill (soutenance)
Le flux temps réel ne contient que la journée en cours. Pour backfiller trois journées passées complètes, on génère d'abord leurs mesures (signal du simulateur, quelques pics, environ 0,1 % de DLQ) :
```powershell
docker compose run --rm -v ./tests:/app/tests service-api python tests/generer_historique.py --jours 3
```
Ensuite, en remplaçant les dates : `-s` = J-3, `-e` = **le lendemain du dernier jour**. Les bornes du CLI sont comparées aux *logical dates*, qui tombent à 02:00. Avec `-e 2026-11-22`, la borne vaut le 22 à 00:00 et le run du 22 (logical date 22 à 02:00) serait exclu :
```powershell
docker compose exec service-airflow airflow dags backfill iot_consolidation_quotidienne -s 2026-11-20 -e 2026-11-23
docker compose exec service-airflow bash -c "md5sum /opt/airflow/data-lake/consolidations/*/consolidation.parquet"
# Second passage : même résultat, mêmes empreintes md5, toujours un fichier par jour
docker compose exec service-airflow airflow dags backfill iot_consolidation_quotidienne -s 2026-11-20 -e 2026-11-23 --reset-dagruns -y
docker compose exec service-airflow bash -c "md5sum /opt/airflow/data-lake/consolidations/*/consolidation.parquet"
```
Pour l'alerte d'échec, on lance une journée sans données. Après 2 retries, environ 1 min 30 :
```powershell
docker compose exec service-airflow airflow dags backfill iot_consolidation_quotidienne -s 2026-11-05 -e 2026-11-06
docker compose exec service-airflow cat /opt/airflow/logs/alertes_airflow.log
```

### Question — Moyenne batch ou moyenne des fenêtres streaming ?
```powershell
docker compose cp tests/comparer_batch_stream.js service-db:/tmp/c.js; docker compose exec service-db mongosh iot --quiet /tmp/c.js
```
Les deux divergent légèrement, pour quatre raisons :
- **Événements tardifs au-delà du watermark** : ils sont écartés des fenêtres, mais stockés dans `mesures` et donc comptés par le batch.
- **Pondération des fenêtres** : les fenêtres glissantes (30 s, pas de 10 s) se recouvrent, et chaque mesure appartient à 3 fenêtres. La moyenne simple des moyennes de fenêtres donne le même poids à une fenêtre partielle de 5 mesures qu'à une fenêtre de 60. Il faut au minimum pondérer par `nb_mesures`.
- **Fenêtres à cheval sur minuit** : les fenêtres qui commencent à 23:59:40 et 23:59:50 contiennent des mesures du lendemain. Celles de 00:00:00 en contiennent de la veille, si on les rattache au jour par `fenetre_debut`.
- **Trous et reprises** : une panne de Spark plus longue que la rétention ou que le watermark laisse des fenêtres manquantes ou partielles. Le batch, lui, relit les données brutes.

**Pour un reporting réglementaire, la source de vérité est le batch.** Il est calculé sur la totalité des mesures brutes de la journée, y compris les retardataires, et ses bornes de journée sont exactes. Il est **déterministe et rejouable** : un auditeur peut relancer le même jour et obtenir le même fichier, octet pour octet. Il passe aussi un contrôle qualité bloquant avant publication. Le streaming sert à la **réactivité** (supervision, alertes en quelques secondes), au prix d'une approximation assumée.

## Partie 5 — API

FastAPI, en lecture seule, sur le port 3001. La documentation interactive est sur **http://localhost:3001/docs**.

| Route | Paramètres | Réponse |
|---|---|---|
| `GET /api/capteurs` | — | capteurs connus (ordre naturel) et dernière mesure de chaque type |
| `GET /api/capteurs/{id}/agregats` | `type`, `debut`, `fin` (ISO 8601), `page`, `taille` (≤ 500) | agrégats du plus récent au plus ancien ; 404 si capteur inconnu |
| `GET /api/alertes` | `statut` (`active`/`resolue`), `capteur_id`, `page`, `taille` | alertes triées par date de détection décroissante |
| `GET /api/consolidations` | `date` (YYYY-MM-DD), `capteur_id`, `type`, `page`, `taille` | consolidations du DAG Airflow |

Les réponses paginées ont la forme `{page, taille, total, pages, elements}`. Les paramètres invalides (type inconnu, date mal formée, taille > 500) sont rejetés avec une erreur 422.

```powershell
curl.exe -s http://localhost:3001/api/capteurs
curl.exe -s "http://localhost:3001/api/capteurs/capteur-1/agregats?type=temperature&taille=3"
curl.exe -s "http://localhost:3001/api/capteurs/capteur-1/agregats?type=temperature&debut=2026-11-23T08:00:00Z&fin=2026-11-23T08:05:00Z"
curl.exe -s "http://localhost:3001/api/alertes?statut=active&taille=5"
curl.exe -s "http://localhost:3001/api/consolidations?date=2026-11-22&capteur_id=capteur-1"
```
Sous PowerShell, utiliser `curl.exe` : `curl` seul est un alias d'`Invoke-WebRequest`.

### Question — Pourquoi l'index composé `{capteur_id: 1, type: 1, fenetre_debut: -1}` ?
**La requête optimisée** est celle de `GET /api/capteurs/{id}/agregats?type=…&debut=…&fin=…`, triée par `fenetre_debut` décroissant et paginée :
```js
db.agregats.find({ capteur_id: "capteur-1", type: "temperature",
                   fenetre_debut: { $gte: debut, $lt: fin } })
           .sort({ fenetre_debut: -1 }).limit(50)
```
Elle suit la règle **ESR** (*Equality, Sort, Range*) : d'abord les champs filtrés par égalité (`capteur_id`, `type`), puis le champ qui porte le tri et la plage (`fenetre_debut`).

**Avec un index composé**, MongoDB descend directement dans la portion de l'index qui correspond à `capteur-1 / temperature`. Il y lit les clés **déjà triées** par `fenetre_debut` décroissant, entre `debut` et `fin`, et s'arrête au bout de 50 entrées. Il n'y a ni tri en mémoire, ni document lu inutilement : `totalKeysExamined ≈ nReturned`.

**Avec trois index séparés**, MongoDB n'en utilise en pratique qu'un seul, par exemple `capteur_id`. Il doit alors lire **tous** les agrégats de ce capteur (3 types × 8 640 fenêtres par jour), filtrer `type` et la plage document par document, puis **trier en mémoire** avant de couper à 50 résultats. L'intersection d'index existe, mais elle est rarement choisie et ne fournit jamais l'ordre de tri.

**Préfixes de l'index** : il sert aussi aux requêtes sur `{capteur_id}` seul et sur `{capteur_id, type}`, mais pas à une requête sur `type` seul ou sur `fenetre_debut` seul, qui ne sont pas des préfixes.
- Sans le paramètre `type`, la route n'utilise que le préfixe `capteur_id`. Le tri sur `fenetre_debut` n'est alors plus dans l'ordre de l'index, puisque `type` s'intercale : MongoDB trie en mémoire, ce qui reste acceptable avec la pagination.

**Ordre de tri `-1`** : il correspond à l'usage, les fenêtres les plus récentes d'abord. Pour un tri sur un seul champ, MongoDB sait aussi parcourir un index à l'envers. L'index unique `{capteur_id: 1, type: 1, fenetre_debut: 1}` du sink Spark pourrait donc servir cette requête. Le sens n'est déterminant que pour un tri sur plusieurs champs de directions différentes. On garde l'index exigé par le sujet. En production, on pourrait n'en conserver qu'un seul pour réduire le coût des écritures, puisque chaque index est mis à jour à chaque upsert.

**Limite et amélioration** : avec `skip`, MongoDB parcourt quand même les entrées sautées, et la page 1 000 coûte plus cher que la page 1. Une pagination *keyset* résout ce problème : on passe `avant=<fenetre_debut du dernier élément>`, et la requête devient `fenetre_debut < avant`. Toutes les pages coûtent alors le même prix.
