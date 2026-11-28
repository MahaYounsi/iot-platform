// =====================================================================
//  Initialisation MongoDB : collections + index
//  Exécuté automatiquement par l'image mongo au PREMIER démarrage
//  (volume mongo-data vide). Pour le rejouer : docker compose down -v
// =====================================================================
const iot = db.getSiblingDB("iot");

// --- mesures : mesures brutes valides ---------------------------------
// Clé de dédoublonnage : un capteur ne produit qu'une valeur par type
// à un instant donné -> un doublon strict est neutralisé par upsert.
iot.mesures.createIndex(
  { capteur_id: 1, type: 1, event_time: 1 },
  { unique: true, name: "uniq_mesure" }
);
// Extraction quotidienne par Airflow (bornes sur event_time)
iot.mesures.createIndex({ event_time: 1 }, { name: "idx_event_time" });

// --- agregats : fenêtres glissantes calculées par Spark ---------------
// Clé métier du sink idempotent (exigée partie 3.3)
iot.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: 1 },
  { unique: true, name: "uniq_agregat" }
);
// Index de consultation de l'API (exigé partie 5) :
// filtre d'égalité sur capteur_id/type + tri antichronologique
iot.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: -1 },
  { name: "idx_api_agregats" }
);

// --- alertes : anomalies détectées -----------------------------------
// Au plus UNE alerte active par couple (capteur_id, type)
iot.alertes.createIndex(
  { capteur_id: 1, type: 1 },
  {
    unique: true,
    partialFilterExpression: { statut: "active" },
    name: "uniq_alerte_active",
  }
);
// GET /api/alertes?statut=... trié par date décroissante
iot.alertes.createIndex({ statut: 1, debut: -1 }, { name: "idx_api_alertes" });

// --- dlq : messages rejetés -------------------------------------------
iot.dlq.createIndex({ recu_le: -1 }, { name: "idx_dlq_date" });

// --- consolidations_quotidiennes : produites par le DAG Airflow -------
iot.consolidations_quotidiennes.createIndex(
  { date: 1, capteur_id: 1, type: 1 },
  { unique: true, name: "uniq_consolidation" }
);

print("Index IoT créés.");
