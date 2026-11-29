"""
API REST de consultation (lecture seule) des données IoT.

    GET /api/capteurs                  capteurs connus + dernière mesure par type
    GET /api/capteurs/{id}/agregats    agrégats fenêtrés (filtres type / période, pagination)
    GET /api/alertes                   alertes (filtre statut), triées par date décroissante
    GET /api/consolidations            consolidations quotidiennes du DAG Airflow
    GET /health                        santé du service (utilisé par le healthcheck Docker)

Documentation interactive : http://localhost:3001/docs
"""

import os
import re
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from bson import ObjectId
from fastapi import FastAPI, HTTPException, Path, Query
from pymongo import DESCENDING, MongoClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")

# Le driver gère lui-même le pool de connexions et la reconnexion automatique.
db = MongoClient(MONGO_URL, tz_aware=True, serverSelectionTimeoutMS=5_000)[MONGO_DB]

app = FastAPI(
    title="API Supervision IoT",
    version="1.0.0",
    description="Consultation des agrégats temps réel, alertes et consolidations quotidiennes.",
)


class TypeMesure(str, Enum):
    temperature = "temperature"
    humidite = "humidite"
    vibration = "vibration"


class StatutAlerte(str, Enum):
    active = "active"
    resolue = "resolue"


def serialiser(valeur):
    """Convertit récursivement ObjectId et datetime en JSON (dates ISO 8601 UTC)."""
    if isinstance(valeur, dict):
        return {k: serialiser(v) for k, v in valeur.items()}
    if isinstance(valeur, list):
        return [serialiser(v) for v in valeur]
    if isinstance(valeur, ObjectId):
        return str(valeur)
    if isinstance(valeur, datetime):
        return valeur.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return valeur


def tri_naturel(texte):
    """capteur-2 avant capteur-10."""
    return [int(p) if p.isdigit() else p for p in re.split(r"(\d+)", texte)]


def page(curseur, total, numero, taille):
    return {
        "page": numero,
        "taille": taille,
        "total": total,
        "pages": (total + taille - 1) // taille,
        "resultats": [serialiser(d) for d in curseur],
    }


@app.get("/health", tags=["supervision"])
def health():
    try:
        db.command("ping")
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"MongoDB indisponible : {exc}")
    return {"statut": "ok"}


@app.get("/api/capteurs", tags=["capteurs"])
def lister_capteurs():
    """Capteurs connus avec, pour chaque type, la dernière mesure reçue."""
    capteurs = []
    # distinct + find_one triés : chaque requête est servie par l'index
    # unique (capteur_id, type, event_time).
    for capteur_id in sorted(db.mesures.distinct("capteur_id"), key=tri_naturel):
        dernieres = {}
        for type_mesure in TypeMesure:
            doc = db.mesures.find_one(
                {"capteur_id": capteur_id, "type": type_mesure.value},
                {"_id": 0, "valeur": 1, "event_time": 1},
                sort=[("event_time", DESCENDING)],
            )
            if doc:
                dernieres[type_mesure.value] = serialiser(doc)
        capteurs.append({"capteur_id": capteur_id, "dernieres_mesures": dernieres})
    return {"total": len(capteurs), "capteurs": capteurs}


@app.get("/api/capteurs/{capteur_id}/agregats", tags=["capteurs"])
def agregats_capteur(
    capteur_id: str = Path(..., examples=["capteur-1"]),
    type: Optional[TypeMesure] = Query(None, description="temperature | humidite | vibration"),
    debut: Optional[datetime] = Query(None, description="fenetre_debut >= debut (ISO 8601)"),
    fin: Optional[datetime] = Query(None, description="fenetre_debut < fin (ISO 8601)"),
    page_num: int = Query(1, ge=1, alias="page"),
    taille: int = Query(50, ge=1, le=500),
):
    """
    Agrégats fenêtrés d'un capteur, du plus récent au plus ancien.
    Avec `type`, la requête (égalité capteur_id + type, tri fenetre_debut
    décroissant) est entièrement servie par l'index
    {capteur_id: 1, type: 1, fenetre_debut: -1}, sans tri en mémoire.
    """
    filtre = {"capteur_id": capteur_id}
    if type:
        filtre["type"] = type.value
    if debut or fin:
        filtre["fenetre_debut"] = {}
        if debut:
            filtre["fenetre_debut"]["$gte"] = debut if debut.tzinfo else debut.replace(tzinfo=timezone.utc)
        if fin:
            filtre["fenetre_debut"]["$lt"] = fin if fin.tzinfo else fin.replace(tzinfo=timezone.utc)

    total = db.agregats.count_documents(filtre)
    if total == 0 and not db.mesures.find_one({"capteur_id": capteur_id}, {"_id": 1}):
        raise HTTPException(status_code=404, detail=f"Capteur inconnu : {capteur_id}")
    curseur = (db.agregats.find(filtre, {"_id": 0, "maj_le": 0})
               .sort("fenetre_debut", DESCENDING)
               .skip((page_num - 1) * taille).limit(taille))
    return {"capteur_id": capteur_id, **page(curseur, total, page_num, taille)}


@app.get("/api/alertes", tags=["alertes"])
def lister_alertes(
    statut: Optional[StatutAlerte] = Query(None, description="active | resolue"),
    capteur_id: Optional[str] = None,
    page_num: int = Query(1, ge=1, alias="page"),
    taille: int = Query(50, ge=1, le=500),
):
    """Alertes triées par date de début décroissante (index {statut: 1, debut: -1})."""
    filtre = {}
    if statut:
        filtre["statut"] = statut.value
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    total = db.alertes.count_documents(filtre)
    curseur = (db.alertes.find(filtre, {"anomalies": {"$slice": -5}})
               .sort("debut", DESCENDING)
               .skip((page_num - 1) * taille).limit(taille))
    return page(curseur, total, page_num, taille)


@app.get("/api/consolidations", tags=["consolidations"])
def lister_consolidations(
    date: Optional[str] = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$", description="YYYY-MM-DD"),
    capteur_id: Optional[str] = None,
    type: Optional[TypeMesure] = None,
    page_num: int = Query(1, ge=1, alias="page"),
    taille: int = Query(100, ge=1, le=500),
):
    """Consolidations quotidiennes produites par le DAG Airflow, de la plus récente à la plus ancienne."""
    filtre = {}
    if date:
        filtre["date"] = date
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    if type:
        filtre["type"] = type.value
    total = db.consolidations_quotidiennes.count_documents(filtre)
    curseur = (db.consolidations_quotidiennes.find(filtre, {"_id": 0})
               .sort([("date", DESCENDING), ("capteur_id", 1), ("type", 1)])
               .skip((page_num - 1) * taille).limit(taille))
    return page(curseur, total, page_num, taille)
