// Exécuté automatiquement par l'image mongo au PREMIER démarrage (volume mongo-data vide).
db = db.getSiblingDB("iot");

// Clé métier des agrégats : garantit l'idempotence du sink Spark (partie 3.3)
db.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: 1 },
  { unique: true, name: "uniq_capteur_type_fenetre" }
);

// Index exigé partie 5 : filtre capteur + type, tri par fenêtre décroissante
db.agregats.createIndex(
  { capteur_id: 1, type: 1, fenetre_debut: -1 },
  { name: "idx_api_agregats" }
);

// Alertes : une seule alerte active par (capteur, type, fenêtre)
db.alertes.createIndex({ capteur_id: 1, type: 1, fenetre_debut: 1 }, { unique: true });
db.alertes.createIndex({ statut: 1, detectee_le: -1 });

// Mesures brutes : lecture par jour par le DAG Airflow
db.mesures.createIndex({ event_time: 1 });
// Clé naturelle d'une mesure : un capteur n'émet qu'une valeur par type à un instant donné.
// Un doublon strict (même message publié deux fois) est donc absorbé par l'upsert.
db.mesures.createIndex({ capteur_id: 1, type: 1, event_time: 1 }, { unique: true });

// Consolidations quotidiennes : upsert idempotent du DAG
db.consolidations_quotidiennes.createIndex(
  { date: 1, capteur_id: 1, type: 1 },
  { unique: true }
);

db.dlq.createIndex({ recu_le: -1 });
