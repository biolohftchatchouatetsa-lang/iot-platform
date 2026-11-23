"""
API REST de consultation (lecture seule) des données produites par le pipeline.

    GET /api/capteurs                    capteurs connus + dernière mesure par type
    GET /api/capteurs/{id}/agregats      agrégats fenêtrés d'un capteur (filtres type / période, pagination)
    GET /api/alertes                     alertes filtrables par statut, triées par date décroissante
    GET /api/consolidations              consolidations quotidiennes du DAG Airflow
    GET /health                          sonde utilisée par le healthcheck Docker

Documentation interactive : http://localhost:3001/docs
"""
import os
import re
from datetime import datetime
from enum import Enum
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from pymongo import ASCENDING, DESCENDING, MongoClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
TAILLE_MAX = 500

app = FastAPI(title="IoT Platform API", version="1.0.0",
              description="Consultation des mesures, agrégats, alertes et consolidations IoT")

_db = None


def get_db():
    global _db
    if _db is None:
        _db = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5_000, tz_aware=True).get_default_database()
    return _db


class TypeMesure(str, Enum):
    temperature = "temperature"
    humidite = "humidite"
    vibration = "vibration"


class Statut(str, Enum):
    active = "active"
    resolue = "resolue"


def nettoyer(doc: dict) -> dict:
    """Retire l'_id Mongo (non sérialisable, sans intérêt pour le client)."""
    doc.pop("_id", None)
    return doc


def ordre_naturel(capteur_id: str):
    """capteur-2 avant capteur-10."""
    nombre = re.search(r"(\d+)$", capteur_id)
    return (capteur_id.rstrip("0123456789"), int(nombre.group(1)) if nombre else 0)


def page_de(curseur, total: int, page: int, taille: int) -> dict:
    return {
        "page": page,
        "taille": taille,
        "total": total,
        "pages": (total + taille - 1) // taille,
        "elements": [nettoyer(d) for d in curseur],
    }


@app.get("/health")
def health():
    get_db().command("ping")
    return {"status": "ok"}


@app.get("/api/capteurs")
def lister_capteurs():
    """Capteurs connus et, pour chaque type, la dernière mesure reçue."""
    db = get_db()
    capteurs = {}
    for capteur_id in db.mesures.distinct("capteur_id"):
        dernieres = {}
        for type_mesure in TypeMesure:
            # Lecture via l'index unique (capteur_id, type, event_time), parcouru à l'envers
            doc = db.mesures.find_one(
                {"capteur_id": capteur_id, "type": type_mesure.value},
                {"_id": 0, "valeur": 1, "event_time": 1},
                sort=[("event_time", DESCENDING)])
            if doc:
                dernieres[type_mesure.value] = doc
        capteurs[capteur_id] = dernieres
    return [{"capteur_id": c, "derniere_mesure": capteurs[c]} for c in sorted(capteurs, key=ordre_naturel)]


@app.get("/api/capteurs/{capteur_id}/agregats")
def agregats_capteur(
    capteur_id: str,
    type: Optional[TypeMesure] = Query(None, description="temperature | humidite | vibration"),
    debut: Optional[datetime] = Query(None, description="fenetre_debut >= debut (ISO 8601, ex. 2026-11-23T08:00:00Z)"),
    fin: Optional[datetime] = Query(None, description="fenetre_debut < fin (ISO 8601)"),
    page: int = Query(1, ge=1),
    taille: int = Query(50, ge=1, le=TAILLE_MAX),
):
    """Agrégats fenêtrés, du plus récent au plus ancien.

    Avec `type`, la requête suit exactement l'index {capteur_id: 1, type: 1, fenetre_debut: -1} :
    égalité sur les deux premiers champs, plage et tri sur le troisième."""
    db = get_db()
    filtre = {"capteur_id": capteur_id}
    if type:
        filtre["type"] = type.value
    if debut or fin:
        filtre["fenetre_debut"] = {k: v for k, v in (("$gte", debut), ("$lt", fin)) if v}

    total = db.agregats.count_documents(filtre)
    if total == 0 and not db.mesures.find_one({"capteur_id": capteur_id}, {"_id": 1}):
        raise HTTPException(status_code=404, detail=f"Capteur inconnu : {capteur_id}")
    curseur = (db.agregats.find(filtre)
               .sort([("fenetre_debut", DESCENDING), ("type", ASCENDING)])
               .skip((page - 1) * taille).limit(taille))
    return page_de(curseur, total, page, taille)


@app.get("/api/alertes")
def lister_alertes(
    statut: Optional[Statut] = Query(None, description="active | resolue"),
    capteur_id: Optional[str] = None,
    page: int = Query(1, ge=1),
    taille: int = Query(50, ge=1, le=TAILLE_MAX),
):
    """Alertes triées par date de détection décroissante."""
    db = get_db()
    filtre = {}
    if statut:
        filtre["statut"] = statut.value
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    total = db.alertes.count_documents(filtre)
    curseur = (db.alertes.find(filtre)
               .sort([("detectee_le", DESCENDING), ("event_time", DESCENDING)])
               .skip((page - 1) * taille).limit(taille))
    return page_de(curseur, total, page, taille)


@app.get("/api/consolidations")
def lister_consolidations(
    date: Optional[str] = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$", description="YYYY-MM-DD"),
    capteur_id: Optional[str] = None,
    type: Optional[TypeMesure] = None,
    page: int = Query(1, ge=1),
    taille: int = Query(50, ge=1, le=TAILLE_MAX),
):
    """Consolidations quotidiennes produites par le DAG Airflow, de la plus récente à la plus ancienne."""
    db = get_db()
    filtre = {}
    if date:
        filtre["date"] = date
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    if type:
        filtre["type"] = type.value
    total = db.consolidations_quotidiennes.count_documents(filtre)
    curseur = (db.consolidations_quotidiennes.find(filtre)
               .sort([("date", DESCENDING), ("capteur_id", ASCENDING), ("type", ASCENDING)])
               .skip((page - 1) * taille).limit(taille))
    return page_de(curseur, total, page, taille)
