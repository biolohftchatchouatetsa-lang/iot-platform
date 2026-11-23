// Compare, pour une journee consolidee, la moyenne du DAG batch et celle des fenetres streaming.
//   docker compose cp tests/comparer_batch_stream.js service-db:/tmp/c.js
//   docker compose exec service-db mongosh iot --quiet /tmp/c.js
const jour = db.consolidations_quotidiennes.find().sort({ date: -1 }).limit(1).toArray()[0]?.date;
if (!jour) { print("Aucune consolidation : lancer d'abord le DAG"); quit(); }
const debut = new Date(jour + "T00:00:00Z"), fin = new Date(debut.getTime() + 86400000);
print(`Journee ${jour} : moyenne batch / moyenne simple des fenetres / moyenne ponderee par nb_mesures`);
db.consolidations_quotidiennes.find({ date: jour }).sort({ capteur_id: 1, type: 1 }).limit(9).forEach(c => {
  const s = db.agregats.aggregate([
    { $match: { capteur_id: c.capteur_id, type: c.type, fenetre_debut: { $gte: debut, $lt: fin } } },
    { $group: { _id: null, simple: { $avg: "$moyenne" },
                somme: { $sum: { $multiply: ["$moyenne", "$nb_mesures"] } }, n: { $sum: "$nb_mesures" } } }
  ]).toArray()[0];
  const fmt = (x) => (x === undefined || x === null) ? "  (aucune fenetre)" : x.toFixed(4).padStart(10);
  print(`${(c.capteur_id + "/" + c.type).padEnd(24)} ${fmt(c.moyenne)} ${fmt(s?.simple)} ${fmt(s ? s.somme / s.n : null)}`);
});
