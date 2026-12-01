# Plateforme de supervision IoT en temps réel

Pipeline de données **Kafka → Spark Structured Streaming → MongoDB**, consolidé chaque nuit par **Airflow** et consultable via une **API REST** (FastAPI).

```
 service-producer ──► service-kafka ──► service-spark ──► service-db (MongoDB) ◄── service-api (:3001)
 10 capteurs x 3 types  topic iot.mesures   fenêtres 30 s / 10 s   mesures, agregats,          ▲
 toutes les 500 ms      6 partitions        watermark 1 min        alertes, dlq,               │
 clé = capteur_id       clé = capteur_id    DLQ, alertes,          consolidations_quotidiennes │
                                            checkpoint (volume)            ▲                    │
                                                                           │                    │
                         service-airflow (:8080) ── DAG quotidien 02:00 ───┘── data-lake Parquet
                         + service-airflow-db (PostgreSQL, métadonnées Airflow)
```

| Collection MongoDB | Écrite par | Clé d'idempotence |
|---|---|---|
| `mesures` | Spark (requête `mesures`) | index unique `(capteur_id, type, event_time)` |
| `agregats` | Spark (requête `agregats`) | index unique `(capteur_id, type, fenetre_debut)` |
| `alertes` | Spark (détection 3.2) | une seule alerte `active` par couple (index unique partiel) |
| `dlq` | Spark | `_id = topic-partition-offset` du message Kafka |
| `consolidations_quotidiennes` | Airflow | index unique `(date, capteur_id, type)` |

---

## 1. Lancement

Prérequis : Docker 24+ et Docker Compose v2 (environ 6 Go de RAM alloués à Docker).

```bash
git clone <url-du-depot> iot-platform
cd iot-platform
cp .env.example .env          # optionnel : toutes les variables ont une valeur par défaut
docker compose up -d --build  # ~3 min au premier build
docker compose ps             # tous les services doivent être « healthy » ou « Up »
```

| Service | URL / adresse | Identifiants |
|---|---|---|
| API REST (FastAPI) | http://localhost:3001/api/capteurs, documentation : http://localhost:3001/docs | — |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MongoDB | `mongodb://localhost:27017/iot` (mongosh, Compass) | — |
| Kafka (depuis l'hôte) | `localhost:29092` (réseau Docker : `service-kafka:9092`) | — |

Repartir de zéro (supprime toutes les données, checkpoints compris) : `docker compose --profile tests down -v`.

### Vérifications de la grille

```bash
# Utilisateurs non-root des services applicatifs
for s in service-producer service-spark service-airflow service-api; do echo -n "$s : "; docker compose exec $s id; done
#   service-producer : uid=10001(app)    service-spark : uid=185(spark)
#   service-airflow  : uid=50000(airflow) service-api  : uid=10001(app)

# Topic : 6 partitions
docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures

# Consommation témoin d'une partition : un seul capteur par message, toujours le même
docker compose exec service-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic iot.mesures --partition 3 --offset latest --max-messages 6 --property print.key=true

# Index MongoDB
docker compose exec service-db mongosh iot --quiet --eval "db.agregats.getIndexes()"
```

Répartition observée des 10 clés sur les 6 partitions (hachage murmur2 de Kafka) :

| Partition | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|---|
| Capteurs | 1, 4, 5, 8 | 3, 6 | 2, 7 | 10 | *(aucun)* | 9 |

Avec seulement 10 clés, le hachage est déséquilibré : la partition 0 porte 40 % du trafic et la partition 4 est vide. C'est le prix de la garantie d'ordre par capteur (voir ADR).

---

## 2. Démonstrations (soutenance)

> Les commandes sont écrites pour un shell **bash** (Linux, macOS, Git Bash sous Windows). Sous Windows PowerShell 5.1, celles qui passent du JavaScript à `mongosh --eval` avec des guillemets doubles imbriqués échouent : PowerShell retire ces guillemets avant de les transmettre à Docker. Les scripts Python lancés par `service-tests` fonctionnent avec n'importe quel shell.

### 2.1 Cas limites : watermark, désordre, doublons, DLQ, anomalie

```bash
docker compose --profile tests run --rm service-tests      # ~90 s, injection + vérification automatique
```

Le script [tests/inject_edge_cases.py](tests/inject_edge_cases.py) injecte chaque cas sur un capteur de test dédié, puis vérifie le résultat dans MongoDB. La trace d'une exécution est dans [tests/trace_inject_edge_cases.log](tests/trace_inject_edge_cases.log) (16/16 contrôles réussis).

| Cas injecté | Comportement observé |
|---|---|
| Retard de 5 à 45 s | intégré dans les bonnes fenêtres (`nb_mesures` exact) |
| Retard de 90 à 180 s | **écarté par le watermark** : aucune fenêtre, mais conservé dans `mesures` (le batch le comptera) |
| `event_time` non monotone | rangé dans la fenêtre de son `event_time`, pas selon l'ordre d'arrivée |
| Doublon strict (2 envois) | 1 seul document `mesures`, `nb_mesures` non gonflé |
| JSON invalide, champ manquant, valeur non numérique, type inconnu, hors bornes, `event_time` invalide ou futur | document `dlq` avec message brut, raison et horodatage ; le job continue |
| Base stable puis pic | alerte `active`, puis `resolue` après une fenêtre complète sans valeur hors seuil |

```bash
docker compose exec service-db mongosh iot --quiet --eval 'db.dlq.find({}, {message_brut:1, raison:1, recu_le:1}).sort({recu_le:-1}).limit(5)'
```

### 2.2 Arrêt brutal de Spark et reprise par checkpoint

```bash
# Comptage avant (et vérification d'absence de doublons)
Q='const d=db.agregats.aggregate([{$group:{_id:{c:"$capteur_id",t:"$type",f:"$fenetre_debut"},n:{$sum:1}}},{$match:{n:{$gt:1}}}]).toArray().length; print("agregats =", db.agregats.countDocuments(), "| doublons =", d)'
docker compose exec service-db mongosh iot --quiet --eval "$Q"

docker kill iot-platform-service-spark-1      # (1) arrêt brutal (SIGKILL) pendant l'ingestion
docker compose up -d service-spark            # (2) relance : reprise depuis le checkpoint
docker compose logs -f service-spark          #     les numéros de batch reprennent là où ils s'étaient arrêtés

docker compose exec service-db mongosh iot --quiet --eval "$Q"   # (3) doublons = 0
# Fenêtres couvrant la coupure : toutes complètes (60 mesures = 30 s x 2 mesures/s)
docker compose exec service-db mongosh iot --quiet --eval 'db.agregats.find({capteur_id:"capteur-3", type:"vibration"}, {_id:0, fenetre_debut:1, nb_mesures:1}).sort({fenetre_debut:-1}).skip(3).limit(12)'
```

> **Remarque :** sur les versions récentes de Docker (constaté sur Docker 29), un `docker kill` est traité comme un arrêt manuel : `restart: unless-stopped` ne relance pas le conteneur, d'où le `docker compose up -d`. Pour simuler un vrai crash du job, avec relance automatique par Docker (RestartCount +1) :
> `docker compose exec service-spark pkill -9 -f streaming.py`

Résultat mesuré : 2 250 agrégats et 0 doublon avant le kill ; après la reprise, 0 doublon et toutes les fenêtres de la période de coupure à 60/60 mesures.

### 2.3 Passage à l'échelle

```bash
SPARK_REPLICAS=2 docker compose up -d --scale service-spark=2 service-spark
docker compose logs service-spark | grep Instance
#   iot-platform-service-spark-1 : partitions [0, 2, 4]   (capteurs 1, 2, 4, 5, 7, 8)
#   iot-platform-service-spark-2 : partitions [1, 3, 5]   (capteurs 3, 6, 9, 10)
```

Résultat mesuré à 2 instances : 270 fenêtres complètes, soit 30 couples × 9 fenêtres, toutes à 60 mesures, et 0 doublon. Retour à une instance : `docker compose up -d --scale service-spark=1 service-spark`.

### 2.4 Airflow : backfill de 3 jours idempotent

Le streaming ne produit que des données temps réel. Pour les journées passées, on génère un historique (directement dans MongoDB, puisque Kafka et le watermark écarteraient à raison des événements vieux de plusieurs jours) :

```bash
docker compose --profile tests run --rm service-tests python seed_historique.py   # J-3, J-2, J-1
```

Backfill (remplacer les dates : `-s` = J-3, `-e` = J, aujourd'hui). Le run de logical date `D 02:00` consolide la journée `D`. On met le DAG en pause le temps du backfill (explication ci-dessous) :

```bash
docker compose exec service-airflow airflow dags pause iot_consolidation_quotidienne

# Passage 1, puis passage 2 (même commande). --reset-dagruns force la ré-exécution :
# sans cette option, Airflow sauterait les runs déjà réussis.
docker compose exec service-airflow airflow dags backfill -s 2026-11-26 -e 2026-11-29 --reset-dagruns -y iot_consolidation_quotidienne
docker compose exec service-airflow airflow dags backfill -s 2026-11-26 -e 2026-11-29 --reset-dagruns -y iot_consolidation_quotidienne

docker compose exec service-airflow airflow dags unpause iot_consolidation_quotidienne
```

> `-e 2026-11-28` ne produirait que 2 runs : la borne de fin est le 28 à 00:00, donc le run du 28 à 02:00 est exclu.

> **Pourquoi la pause ?** Le DAG est actif dès le déploiement : au démarrage, le scheduler lance de lui-même le run de la dernière période écoulée (J-2), un run de type *scheduled*. `--reset-dagruns` remet ce run en file d'attente ; si le DAG est actif, le scheduler le reprend aussitôt, et le backfill s'arrête sur l'erreur « Backfill cannot be created … already scheduled in a RUNNING state » (Airflow refuse de convertir en backfill un run que le scheduler est en train d'exécuter). En pause, le scheduler ne touche plus au run et le backfill l'exécute lui-même. Le contenu produit est le même dans les deux modes : l'empreinte du jour traité par le run automatique est identique à celle des backfills.

Preuve d'idempotence, à lancer après chaque passage (sans date : les 3 journées avant aujourd'hui) :

```bash
docker compose --profile tests run --rm service-tests python empreinte_consolidations.py
#   journée      documents  empreinte MD5 du contenu
#   2026-11-26          30  ...      <- identique d'un passage à l'autre
docker compose exec service-airflow find /opt/airflow/data-lake -type f
```

(Sous Git Bash, préfixer la commande `find` par `MSYS_NO_PATHCONV=1`, sinon le chemin `/opt/...` est réécrit en `C:/Program Files/Git/opt/...`.)

Résultat mesuré : empreintes MD5 identiques entre les deux passages, et un seul fichier par jour (`consolidations/date=YYYY-MM-DD/consolidation_YYYYMMDD.parquet`).

Échecs et alerte :

```bash
# Journée défectueuse (5 % de DLQ) : quality_check échoue avec un message explicite
docker compose --profile tests run --rm service-tests python seed_historique.py --date 2026-11-20 --taux-dlq 0.05
docker compose exec service-airflow airflow dags backfill -s 2026-11-20 -e 2026-11-21 iot_consolidation_quotidienne
docker compose exec service-airflow cat /opt/airflow/logs/alertes_airflow.log
#  (ces journées anciennes ne sont pas touchées par le scheduler : pas besoin de pause)
#  ... | ECHEC DEFINITIF | tache=quality_check | journee=2026-11-20 | ... | erreur=Contrôle qualité KO pour le 2026-11-20 :
#      taux de messages en DLQ trop élevé : 5.00% (4547 rejets / 90947 messages, seuil 2%)
```

Une journée sans données fait échouer `extract` après 2 retries (backoff exponentiel), puis écrit une ligne d'alerte.

### 2.5 API

```bash
curl -s localhost:3001/api/capteurs
curl -s "localhost:3001/api/capteurs/capteur-3/agregats?type=vibration&taille=5"
curl -s "localhost:3001/api/capteurs/capteur-3/agregats?type=vibration&debut=2026-11-29T00:05:00Z&fin=2026-11-29T00:06:00Z&page=2&taille=2"
curl -s "localhost:3001/api/alertes?statut=active"
curl -s "localhost:3001/api/alertes?statut=resolue&taille=3"
curl -s "localhost:3001/api/consolidations?date=2026-11-27"
```

---

## 3. Note de décision d'architecture (ADR)

**Contexte.** On attend 60 mesures/s (10 capteurs × 3 types × 2/s), un agrégat cohérent par couple (capteur, type) en temps événementiel, un résultat exact malgré les crashs, retards et doublons, et une consolidation quotidienne rejouable.

| # | Décision | Justification | Compromis accepté |
|---|---|---|---|
| 1 | **Kafka en mode KRaft**, un seul broker, topic créé explicitement (6 partitions) par un conteneur `service-kafka-init` ; `auto.create.topics` désactivé | Pas de ZooKeeper (déprécié). Créer le topic explicitement garantit 6 partitions avant le premier envoi : un topic auto-créé aurait 1 partition | Pas de réplication (RF = 1) : la perte du broker perd les données non consommées. En production : 3 brokers, RF = 3, `min.insync.replicas=2` |
| 2 | **Clé de message = `capteur_id`**, `acks=all` | Toutes les mesures d'un capteur vont dans une même partition, donc dans l'ordre et chez un même consommateur (voir Q2) | Répartition déséquilibrée avec 10 clés (partition 4 vide) |
| 3 | **Image `apache/spark:3.5.7-java17-python3`** au lieu d'`apache/spark-py` | Le dépôt `apache/spark-py` s'arrête à la v3.4.0, or le sujet exige Spark 3.5+. `apache/spark` est l'image officielle qui lui succède ; elle fournit l'utilisateur non privilégié `spark` (uid 185). Le connecteur Kafka est intégré à l'image au build (pas de `--packages` au démarrage) | — |
| 4 | **Deux requêtes de streaming** avec checkpoints séparés : `mesures` (validation, DLQ, mesures brutes, alertes) et `agregats` (fenêtres) | Chaque requête a une seule responsabilité. Les mesures brutes, y compris les événements trop tardifs pour le streaming, sont conservées pour le batch | Le topic est lu deux fois |
| 5 | **Mode de sortie `update` + upsert idempotent** avec garde de monotonie (`nb_mesures` ne régresse jamais) | Agrégats visibles en quelques secondes ; une fenêtre réémise est réécrite au même endroit (index unique). La garde empêche une version partielle d'écraser une version plus complète (relecture depuis un ancien checkpoint, changement du nombre d'instances) | Le mode `append` n'écrirait chaque fenêtre qu'une fois, mais avec 1 min 30 s de latence (watermark + taille de fenêtre) |
| 6 | **Dédoublonnage dans Spark** (`dropDuplicatesWithinWatermark` sur `capteur_id, type, event_time`) **en plus** de l'upsert | L'upsert empêche les doublons *dans MongoDB*, mais un message publié deux fois serait compté deux fois dans `count` et `avg`. Le watermark purge l'état de dédoublonnage | Deux mesures légitimes avec le même `event_time` à la milliseconde seraient fusionnées |
| 7 | **Bornes physiques → DLQ** (ex. humidité 150 %) | Une valeur physiquement impossible est une panne du capteur, pas une anomalie métier | Le contrôle qualité Airflow sur les bornes devient une défense en profondeur |
| 8 | **Référence d'anomalie calculée depuis `mesures`** (tranches de 10 s agrégées dans MongoDB) | La fenêtre précédente complète est connue dès que ses mesures sont écrites, sans attendre la requête `agregats` : pas de course entre les deux requêtes | Une requête d'agrégation MongoDB par couple et par micro-batch |
| 9 | **Bruit simulé borné `a·sin(U)`** et bases déterministes dans le producteur | Avec un bruit gaussien (4,6 % au-delà de 2σ) ou uniforme (marge de 15 %), la règle des 2σ produit des faux positifs en continu. Avec l'arcsinus, 2σ = 1,41a (41 % de marge) : seules les anomalies injectées (6 à 10a, une toutes les 20 s) sont détectées | Distribution moins « naturelle » qu'une gaussienne |
| 10 | **Scaling Spark par affectation explicite des partitions** (`SPARK_REPLICAS`, option Kafka `assign`) et checkpoint par instance, nommé d'après la réplique (DNS Docker) | La source Kafka de Spark n'utilise **pas** la répartition des groupes de consommateurs : sans affectation, chaque instance lirait les 6 partitions. Deux instances sur un même checkpoint se corrompraient | Changer le nombre d'instances crée de nouveaux checkpoints, qui relisent le topic depuis le début (résultat juste grâce à l'idempotence, mais coûteux). En production, on ajouterait plutôt des executors à un même job Spark (cluster) |
| 11 | **Airflow : LocalExecutor + PostgreSQL** (service supplémentaire `service-airflow-db`) | SQLite n'accepte qu'un écrivain : un `airflow dags backfill` en parallèle du scheduler provoque des erreurs « database is locked », risque inacceptable en démo live | Un 7e conteneur |
| 12 | **Staging Parquet entre `extract` et `consolidate`**, calculs faits avec pyarrow | Extraction par lots (mémoire bornée, environ 5 M mesures par jour en régime réel), tâches découplées et rejouables séparément | Écriture disque intermédiaire |
| 13 | **`catchup=False`** + backfill explicite | Au déploiement, Airflow ne lance pas tous les jours depuis `start_date` ; le rattrapage est un acte délibéré (`airflow dags backfill` ignore `catchup`) | — |

---

## 4. Réponses aux questions

### Q1.1 — `depends_on: condition: service_healthy` et stratégie de reconnexion

Un `depends_on` simple n'attend que le *démarrage du conteneur*. Or Kafka met 10 à 20 s à accepter des connexions après le lancement de son processus, et MongoDB quelques secondes.
- **service-producer** démarré trop tôt : `NoBrokersAvailable`, et de plus le topic n'existe pas encore. Il attend donc `service-kafka` *healthy* (le healthcheck exécute réellement `kafka-topics --list`) **et** la fin de `service-kafka-init` (`service_completed_successfully`), qui crée le topic à 6 partitions. Sans cette attente, un premier envoi pourrait auto-créer un topic à 1 partition.
- **service-spark** : la source Kafka échouerait à récupérer les métadonnées du topic et le premier `foreachBatch` à se connecter à MongoDB. La requête s'arrêterait avant même son premier micro-batch.

Le healthcheck ne protège **que le démarrage**. En cours de vie :
- **Producteur → Kafka** : `kafka-python` se reconnecte seul (`reconnect_backoff_ms` = 500 ms, jusqu'à 10 s) et renvoie les messages en échec (`retries=10`, `acks=all`). Si le broker reste injoignable au-delà de `max_block_ms` (30 s), le producteur est recréé avec un backoff exponentiel (1, 2, 4… 30 s) au lieu de crasher. Voir `creer_producteur()` dans [producer.py](producer/src/producer.py).
- **Spark → Kafka** : le client Kafka réessaie ; si le broker reste absent, la requête échoue et Docker relance le conteneur (`restart: unless-stopped`), qui reprend **depuis le checkpoint**. Aucun offset n'est perdu, car ils ne sont validés qu'après l'écriture.
- **Spark/API/Airflow → MongoDB** : pymongo gère un pool avec reconnexion automatique et `retryWrites=true`. Les sinks Spark ajoutent un backoff exponentiel (1 à 16 s, 6 essais, `avec_retry` dans [sinks.py](spark/jobs/sinks.py)), puis font échouer le batch, qui est rejoué au redémarrage. Les écritures étant idempotentes, ce rejeu est sans effet de bord. Côté Airflow : `retries=2` avec backoff exponentiel.

### Q1.2 — Pourquoi ces volumes ?

- **`spark-checkpoints:/checkpoints`** : le checkpoint contient les offsets Kafka de chaque micro-batch (journal *offsets* et *commits*), le watermark courant et **l'état** des opérateurs (fenêtres en cours, clés de dédoublonnage). Sur un volume, il survit à `docker kill` et à la recréation du conteneur : Spark rejoue le dernier batch non validé avec exactement les mêmes offsets et le même état. Sans volume, le conteneur recréé repartirait de `startingOffsets=earliest` (tout relire) avec un état vide.
- **`mongo-data:/data/db`** : les fichiers de données MongoDB. Sans volume, un `docker compose down` ou un rebuild effacerait toutes les mesures, tous les agrégats et toutes les consolidations. Le script d'index [mongo/init-indexes.js](mongo/init-indexes.js) n'est d'ailleurs exécuté qu'au premier démarrage, sur un volume vide.
- Également : `kafka-data` (le journal Kafka, sans quoi les checkpoints Spark pointeraient vers des offsets inexistants), `data-lake` (exports Parquet), `airflow-logs` (logs et `alertes_airflow.log`), `airflow-db-data` (historique des DAG runs).

### Q2.1 — Pourquoi `key=capteur_id` plutôt que sans clé ?

Sans clé, le producteur répartit les messages entre partitions (round-robin ou *sticky partitioner*) : les mesures d'un même capteur se dispersent sur les 6 partitions. Avec `key=capteur_id`, `partition = murmur2(clé) mod 6`, donc **toutes les mesures d'un capteur vont dans la même partition**, où Kafka garantit l'ordre. Chaque partition n'étant lue que par un consommateur à la fois, un capteur est traité entièrement par une seule instance.

Si deux instances recevaient chacune une partie des messages d'un même capteur, chacune calculerait, pour la même fenêtre `(capteur, type, [t, t+30 s[)`, un agrégat **partiel**. Par exemple 30 mesures sur 60 : une moyenne, un min/max et un écart-type calculés sur un demi-échantillon, et un `nb_mesures` divisé par deux. Les deux écriraient sur la même clé métier : avec un upsert, la dernière écriture gagne et l'autre moitié des données disparaît. Sans clé unique, on aurait deux documents contradictoires. Combiner des agrégats partiels exigerait de stocker des agrégats additifs (somme, somme des carrés, nombre) et une étape de fusion supplémentaire. De même, chaque instance aurait son propre watermark, calculé sur une vision partielle du flux, et la détection d'anomalies (comparaison à la fenêtre précédente) se ferait sur des références tronquées.

### Q2.2 — `event_time` vs temps d'arrivée vs temps de traitement

- **Temps événementiel (`event_time`)** : l'instant de la mesure, horodaté par le capteur. C'est la seule grandeur qui a un sens physique.
- **Temps d'ingestion** (timestamp Kafka, `kafka.timestamp` dans la DLQ) : l'instant où le message est arrivé dans Kafka. Il s'en écarte à cause de la latence réseau, des capteurs qui bufferisent hors connexion, des renvois.
- **Temps de traitement** : l'instant où Spark traite le micro-batch. Il dépend en plus de la charge, de l'intervalle de déclenchement, des crashs et des rattrapages (après une coupure de 10 min, 10 min de données sont traitées en quelques secondes).

Le fenêtrage doit reposer sur **`event_time`**. Le résultat ne dépend alors que des données, et non du moment ni de l'ordre où elles sont traitées : une mesure en retard ou arrivée dans le désordre tombe dans la bonne fenêtre (démontré par `test-retard` et `test-desordre`), et un rejeu après crash produit les mêmes fenêtres. En temps de traitement, une coupure de 5 min viderait 5 min de fenêtres puis en surchargerait une seule. Le prix à payer est le **watermark** : il faut décider combien de temps attendre les retardataires (ici 1 min), au-delà de quoi un événement est écarté.

### Q3.4 — Pourquoi le partitionnement par `capteur_id` rend le scaling sûr ?

Avec `SPARK_REPLICAS=2`, l'instance 1 lit les partitions 0, 2 et 4, l'instance 2 les partitions 1, 3 et 5. La clé de partitionnement étant `capteur_id`, **chaque capteur est dans une seule partition, donc traité par une seule instance** : les fenêtres de ses trois couples (capteur, type) sont complètes. Aucune clé métier `(capteur_id, type, fenetre_debut)` n'est écrite par deux instances, il n'y a ni conflit ni agrégat partiel, et chaque instance a son propre checkpoint. Mesuré : 270 fenêtres sur 270 à 60 mesures avec 2 instances. La détection d'anomalies, qui compare un couple à sa propre fenêtre précédente, reste elle aussi locale à une instance.

Avec un **topic à clé aléatoire**, les mesures d'un capteur seraient réparties sur les 6 partitions, donc sur les 2 instances. Chacune produirait pour chaque fenêtre un agrégat calculé sur environ la moitié des mesures, et les deux upserts sur la même clé s'écraseraient (ici, la garde de monotonie garderait le plus gros des deux : environ 30 mesures au lieu de 60). Moyenne, min, max et écart-type seraient faux, et les seuils d'anomalie calculés sur des demi-échantillons. Les dégâts seraient non déterministes, car ils dépendraient de l'instance qui écrit en dernier.

> Précision honnête : *à l'intérieur* d'un même job Spark, l'agrégation `groupBy(capteur_id, type, window)` fait un *shuffle* par clé. Un job unique serait donc correct même avec des clés aléatoires. C'est quand on multiplie les **jobs indépendants** (ou les consommateurs d'un groupe Kafka) que le partitionnement par clé devient la condition de correction.

### Q4.2 — Moyenne batch vs moyenne des fenêtres de 30 s

Mesure sur 30 min (3 601 mesures par couple) :

| Couple | Moyenne batch (mesures brutes) | Moyenne des moyennes de fenêtres | Σ `nb_mesures` des fenêtres |
|---|---|---|---|
| capteur-1 / temperature | 24,6919 | 24,6920 | 10 803 (= 3 × 3 601) |
| capteur-4 / humidite | 51,4350 | 51,4331 | 10 803 |
| capteur-7 / vibration | 52,0423 | 52,0459 | 10 803 |

Elles **divergent**, faiblement en régime nominal et beaucoup plus en cas d'incident :
1. **Pondération et recouvrement des fenêtres** : avec une fenêtre de 30 s et un pas de 10 s, chaque mesure appartient à 3 fenêtres (d'où Σ `nb_mesures` = 3 × N). Une moyenne de moyennes donne le même poids à une fenêtre de 60 mesures et à une fenêtre incomplète de 20 mesures (début et fin de flux, coupure). Il faudrait au minimum pondérer par `nb_mesures` et ne garder que des fenêtres disjointes (1 sur 3).
2. **Fenêtres à cheval sur minuit** : les fenêtres qui commencent à 23:59:40 et 23:59:50 contiennent des mesures du lendemain, et celles d'avant minuit manquent à la première fenêtre du jour. Le batch découpe exactement sur `[J 00:00, J+1 00:00[`.
3. **Événements au-delà du watermark** : écartés par le streaming mais présents dans `mesures`, donc comptés par le batch (démontré : `test-hors-watermark` a 3 mesures brutes et 0 fenêtre).
4. **Dépendance au découpage des micro-batchs** : en relisant le topic depuis le début avec un *nouveau* checkpoint (observé lors du test de scaling), le watermark avance par lots de 20 000 messages, et ces mêmes événements tardifs ont été **intégrés** (9 fenêtres). La décision du watermark n'est donc pas rejouable à l'identique depuis zéro, alors que le batch l'est.

**Source de vérité pour un reporting réglementaire : la consolidation batch.** Elle est calculée sur l'intégralité des mesures brutes de la journée (événements tardifs compris), sur des bornes calendaires exactes, avec des contrôles qualité bloquants (volume, bornes, taux de DLQ). Elle est **déterministe et rejouable** (backfill idempotent démontré), et archivée en Parquet immuable. Le streaming sert à la supervision opérationnelle : il est rapide mais approximatif par construction (watermark, fenêtres partielles).

### Q5 — Index composé `{capteur_id: 1, type: 1, fenetre_debut: -1}`

La requête principale de l'API, `GET /api/capteurs/{id}/agregats?type=…&debut=…&fin=…`, est **deux égalités** (`capteur_id`, `type`), un **intervalle** sur `fenetre_debut` et un **tri** `fenetre_debut` décroissant, paginé (`skip`/`limit`). Dans un index composé, les entrées sont triées par `capteur_id`, puis par `type`, puis par `fenetre_debut`. Pour un couple donné, les fenêtres sont donc **contiguës et déjà dans l'ordre chronologique inverse**. MongoDB se positionne sur le couple, parcourt l'intervalle de dates et s'arrête après `limit` entrées : pas de tri en mémoire, et seuls les documents renvoyés sont lus. Avec trois index séparés, MongoDB n'en utiliserait qu'un (ou une intersection coûteuse), puis filtrerait et trierait en mémoire.

Plans observés (`explain("executionStats")`, `limit 50`) :

| Filtre | Plan | Clés examinées | Documents lus |
|---|---|---|---|
| `capteur_id` + `type` (préfixe complet), tri `fenetre_debut` -1 | `IXSCAN → FETCH → LIMIT` (aucun `SORT`) | 50 | 50 |
| `capteur_id` + `type` + intervalle sur `fenetre_debut` | `IXSCAN → FETCH → LIMIT` | 50 | 50 |
| `capteur_id` seul (préfixe partiel) | `IXSCAN → SORT → FETCH` (**tri en mémoire**) | 819 | 50 |

Règles illustrées : l'index sert toute requête portant sur un **préfixe** (`capteur_id`, ou `capteur_id + type`). Le tri sur `fenetre_debut` n'est gratuit que si les champs qui le précèdent sont fixés par égalité. C'est pourquoi l'API recommande le filtre `type`, et l'ordre des champs est égalités d'abord, tri/intervalle ensuite (règle ESR : *Equality, Sort, Range*). Un index qui commencerait par `fenetre_debut` ne servirait pas les requêtes par capteur.

Remarque : MongoDB a choisi l'index unique `{capteur_id: 1, type: 1, fenetre_debut: 1}` (celui du sink idempotent) **parcouru à l'envers**. Pour un tri sur un seul champ, le sens du dernier champ est indifférent, car un index se parcourt dans les deux sens. L'index exigé est créé pour la conformité au sujet, mais il fait doublon avec l'index unique. Le sens n'importerait que pour un tri mixte, par exemple `{type: 1, fenetre_debut: -1}` sans filtre sur `type`.

---

## 5. Limites et pistes d'amélioration

- **Kafka mono-broker (RF = 1)** : pas de tolérance à la panne du broker. → 3 brokers, RF = 3, `min.insync.replicas=2`, producteur idempotent.
- **Scaling par affectation statique des partitions** : changer le nombre d'instances implique de nouveaux checkpoints et une relecture complète du topic. → Un seul job Spark sur un cluster (standalone, K8s) avec plus d'executors, ou des offsets de départ initialisés depuis l'ancien checkpoint.
- **Déséquilibre des partitions** (10 clés sur 6 partitions, l'une vide) : plus de partitions, ou une clé composite si l'ordre par capteur n'est pas requis pour tous les traitements.
- **Volume de `mesures`** : environ 5 M documents par jour en régime réel. → Collection *time series* MongoDB ou index TTL après archivage Parquet par le DAG.
- **Taux de DLQ** calculé sur `recu_le` (temps de traitement) alors que les mesures le sont sur `event_time` : léger décalage possible autour de minuit.
- **Alertes** : une alerte reste active si un capteur cesse d'émettre (aucune fenêtre complète observée). → Résolution par timeout, ou alerte « capteur muet ».
- **Sécurité** : pas d'authentification MongoDB ni Kafka, identifiants Airflow par défaut. → SASL/TLS, utilisateurs MongoDB, secrets Docker.

---

## 6. Structure du dépôt

```
iot-platform/
├── docker-compose.yml          <- 7 services + service-tests (profil « tests »)
├── .env.example                <- toutes les variables documentées
├── mongo/init-indexes.js       <- index créés au premier démarrage de MongoDB
├── producer/
│   ├── Dockerfile              <- python:3.11-slim, USER app
│   └── src/producer.py         <- 10 capteurs x 3 types / 500 ms, clé = capteur_id, 1 anomalie / 20 s
├── spark/
│   ├── Dockerfile              <- apache/spark:3.5.7 (python3), USER spark, connecteur Kafka intégré
│   ├── log4j2.properties
│   └── jobs/
│       ├── streaming.py        <- requêtes « mesures » et « agregats », validation, fenêtrage, watermark
│       └── sinks.py            <- écritures MongoDB idempotentes, DLQ, détection d'anomalies
├── airflow/
│   ├── Dockerfile              <- apache/airflow:2.9.3, utilisateur airflow
│   ├── start.sh                <- migration de la base, compte admin, scheduler + webserver
│   └── dags/consolidation.py   <- DAG iot_consolidation_quotidienne
├── api/
│   ├── Dockerfile              <- dépendances copiées avant le code, port 3001, USER app
│   └── src/main.py             <- FastAPI
└── tests/
    ├── Dockerfile
    ├── inject_edge_cases.py    <- cas limites + vérification automatique dans MongoDB
    ├── trace_inject_edge_cases.log
    ├── seed_historique.py      <- historique de journées passées (backfill Airflow)
    └── empreinte_consolidations.py <- MD5 des consolidations (preuve d'idempotence)
```
