// Verifications pour la soutenance. Lancement (PowerShell ou bash) :
//   docker compose cp tests/verifier.js service-db:/tmp/verifier.js
//   docker compose exec service-db mongosh iot --quiet /tmp/verifier.js
// (sorties sans accents : la console Windows les affiche mal)
const ligne = (t) => print("\n=== " + t + " ===");

ligne("Volumes par collection");
["mesures", "agregats", "alertes", "dlq", "consolidations_quotidiennes"].forEach(c =>
  print(c.padEnd(30) + db[c].countDocuments()));

ligne("Doublons sur la cle metier des agregats (attendu : 0)");
print(db.agregats.aggregate([
  { $group: { _id: { c: "$capteur_id", t: "$type", d: "$fenetre_debut" }, n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } }, { $count: "n" }]).toArray()[0]?.n ?? 0);

ligne("Trous dans les fenetres des 15 dernieres minutes (attendu : 0, pas de 10 s)");
const depuis = new Date(Date.now() - 15 * 60 * 1000);
let trous = 0;
db.agregats.aggregate([
  { $match: { fenetre_debut: { $gte: depuis } } },
  { $sort: { fenetre_debut: 1 } },
  { $group: { _id: { c: "$capteur_id", t: "$type" }, debuts: { $push: "$fenetre_debut" } } }
]).forEach(g => {
  for (let i = 1; i < g.debuts.length; i++) {
    const ecart = (g.debuts[i] - g.debuts[i - 1]) / 1000;
    if (ecart !== 10) { trous++; print(`  trou ${g._id.c}/${g._id.t} : ${g.debuts[i - 1].toISOString()} -> ${g.debuts[i].toISOString()}`); }
  }
});
print(trous);

ligne("Nombre de mesures par fenetre (attendu : 60 = 2 mesures/s x 30 s ; les fenetres du demarrage sont partielles)");
db.agregats.aggregate([{ $match: { fenetre_debut: { $gte: depuis } } },
  { $group: { _id: "$nb_mesures", fenetres: { $sum: 1 } } }, { $sort: { _id: 1 } }])
  .forEach(r => print(`  ${r._id} mesures : ${r.fenetres} fenetres`));

ligne("Messages rejetes (dlq) par raison");
db.dlq.aggregate([{ $group: { _id: "$raison", n: { $sum: 1 } } }, { $sort: { n: -1 } }])
  .forEach(r => print(`  ${r._id.padEnd(32)} ${r.n}`));

ligne("Alertes par statut");
db.alertes.aggregate([{ $group: { _id: "$statut", n: { $sum: 1 } } }])
  .forEach(r => print(`  ${r._id.padEnd(10)} ${r.n}`));

ligne("5 dernieres alertes");
db.alertes.find({}, { _id: 0, capteur_id: 1, type: 1, valeur: 1, z_score: 1, statut: 1, event_time: 1 })
  .sort({ event_time: -1 }).limit(5).forEach(a => print("  " + JSON.stringify(a)));
