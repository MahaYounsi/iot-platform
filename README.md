# Plateforme de supervision IoT en temps réel

Pipeline de données Kafka → Spark Structured Streaming → MongoDB, orchestré par Airflow, consultable via une API REST.

## Lancement

```bash
git clone <url-du-depot> iot-platform
cd iot-platform
cp .env.example .env        # optionnel : toutes les variables ont une valeur par défaut
docker compose up -d --build
```

### Vérifications rapides

```bash
# État des services (healthchecks)
docker compose ps

# Le topic iot.mesures existe avec 6 partitions
docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures

# Index MongoDB
docker compose exec service-db mongosh iot --quiet --eval "db.agregats.getIndexes()"
```

### URLs et ports

| Service | Adresse |
|---|---|
| Kafka (réseau Docker) | `service-kafka:9092` |
| Kafka (depuis l'hôte) | `localhost:29092` |
| MongoDB | `mongodb://localhost:27017/iot` |

## Structure

```
iot-platform/
├── docker-compose.yml
├── .env.example
├── mongo/init-indexes.js     <- collections et index créés au premier démarrage
├── producer/
│   ├── Dockerfile            <- python:3.11-slim, utilisateur non-root "app"
│   ├── requirements.txt
│   └── src/producer.py       <- simulateur 10 capteurs x 3 types, clé Kafka = capteur_id
└── README.md
```
