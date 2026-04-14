"""Generador de documentos simulados estilo Padrón SUNAT."""
from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timedelta
from typing import List, Optional

from pymongo.collection import Collection
from pymongo.database import Database
from rich.progress import Progress

from .models import Contribuyente, ObligacionTributaria, RepresentanteLegal

logger = logging.getLogger("sunat.generator")

RAZONES_SOCIALES = [
    "INVERSIONES ANDINAS", "COMERCIAL LIMA", "TRANSPORTES DEL SUR",
    "CONSULTORA PERUANA", "DISTRIBUIDORA AMAZONICA", "TEXTILES MIRAFLORES",
    "AGROPECUARIA HUANCAYO", "MINERA PACIFICO", "CONSTRUCTORA CUSCO",
    "SERVICIOS LOGISTICOS CALLAO", "EXPORTADORA TRUJILLO", "ALIMENTOS AREQUIPA",
]
SUFIJOS = ["S.A.C.", "E.I.R.L.", "S.A.", "S.R.L."]
TIPOS_DOC = ["FACTURA", "BOLETA", "NOTA DE CREDITO", "NOTA DE DEBITO", "GUIA DE REMISION"]
ESTADOS = ["ACTIVO", "BAJA", "SUSPENSION"]
CONDICIONES = ["HABIDO", "NO HABIDO"]
CIIU = ["6201", "4711", "4711", "4520", "1010", "4661", "5610", "4651", "4321"]
UBIGEOS = ["150101", "150102", "150114", "040101", "130101", "080101", "210101", "150136"]
DIRECCIONES = [
    "AV. ABANCAY 491", "JR. AYACUCHO 102", "AV. AREQUIPA 1234",
    "JR. DE LA UNION 567", "AV. BRASIL 890", "AV. JAVIER PRADO 2345",
    "AV. AVIACION 3456", "JR. LAMPA 678", "AV. COLONIAL 4567",
]
NOMBRES = ["JUAN PEREZ", "MARIA GARCIA", "LUIS RODRIGUEZ", "ANA TORRES", "CARLOS MENDOZA"]
CARGOS = ["GERENTE GENERAL", "PRESIDENTE", "DIRECTOR", "REPRESENTANTE LEGAL"]


def _random_ruc() -> str:
    return "20" + "".join(random.choices("0123456789", k=9))


def _random_contribuyente() -> Contribuyente:
    fecha_inscripcion = datetime.utcnow() - timedelta(days=random.randint(30, 7300))
    return Contribuyente(
        ruc=_random_ruc(),
        razon_social=f"{random.choice(RAZONES_SOCIALES)} {random.choice(SUFIJOS)}",
        tipo_contribuyente=random.choice(["JURIDICA", "JURIDICA", "NATURAL"]),
        estado=random.choices(ESTADOS, weights=[85, 10, 5])[0],
        condicion=random.choices(CONDICIONES, weights=[90, 10])[0],
        ubigeo=random.choice(UBIGEOS),
        direccion_fiscal=random.choice(DIRECCIONES),
        actividad_economica=random.choice(CIIU),
        regimen_tributario=random.choice(["GENERAL", "MYPE", "ESPECIAL"]),
        fecha_inscripcion=fecha_inscripcion,
        fecha_inicio_actividades=fecha_inscripcion + timedelta(days=random.randint(1, 90)),
        comprobantes_autorizados=random.sample(TIPOS_DOC, k=random.randint(1, 3)),
        obligaciones_tributarias=[
            ObligacionTributaria(codigo="IGV", periodo_desde="202301"),
            ObligacionTributaria(codigo="RENTA_3RA", periodo_desde="202301"),
        ],
        representantes_legales=[
            RepresentanteLegal(
                dni="".join(random.choices("0123456789", k=8)),
                nombre=random.choice(NOMBRES),
                cargo=random.choice(CARGOS),
            )
        ],
    )


class DataGenerator:
    def __init__(self, db: Database, collection_name: str = "padron_contribuyentes") -> None:
        self.db = db
        self.collection: Collection = db[collection_name]
        self._stop = False

    def stop(self) -> None:
        self._stop = True

    def seed(self, n: int, batch_size: int = 1000) -> int:
        logger.info("Sembrando %d documentos en %s", n, self.collection.name)
        inserted = 0
        with Progress() as progress:
            task = progress.add_task("[green]Seed", total=n)
            while inserted < n:
                batch = [
                    _random_contribuyente().to_mongo_dict()
                    for _ in range(min(batch_size, n - inserted))
                ]
                result = self.collection.insert_many(batch, ordered=False)
                inserted += len(result.inserted_ids)
                progress.update(task, advance=len(result.inserted_ids))
        return inserted

    def stream_inserts(self, rate: int, total: Optional[int] = None) -> int:
        """Inserta a tasa constante (docs/segundo). Bloquea hasta total o stop()."""
        self._stop = False
        interval = 1.0 / max(rate, 1)
        count = 0
        next_t = time.time()
        while not self._stop and (total is None or count < total):
            doc = _random_contribuyente().to_mongo_dict()
            self.collection.insert_one(doc)
            count += 1
            if count % 1000 == 0:
                logger.info("Insertados %d docs (rate objetivo %d/s)", count, rate)
            next_t += interval
            sleep_t = next_t - time.time()
            if sleep_t > 0:
                time.sleep(sleep_t)
            else:
                next_t = time.time()
        return count

    def stream_updates(self, rate: int, total: Optional[int] = None) -> int:
        self._stop = False
        interval = 1.0 / max(rate, 1)
        count = 0
        next_t = time.time()
        while not self._stop and (total is None or count < total):
            sample = list(self.collection.aggregate([{"$sample": {"size": 1}}]))
            if not sample:
                time.sleep(0.5)
                continue
            doc = sample[0]
            self.collection.update_one(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        "estado": random.choice(ESTADOS),
                        "condicion": random.choice(CONDICIONES),
                        "updated_at": datetime.utcnow(),
                    },
                    "$inc": {"version": 1},
                },
            )
            count += 1
            if count % 1000 == 0:
                logger.info("Updates aplicados: %d", count)
            next_t += interval
            sleep_t = next_t - time.time()
            if sleep_t > 0:
                time.sleep(sleep_t)
            else:
                next_t = time.time()
        return count

    def bulk_insert(self, n: int) -> int:
        batch = [_random_contribuyente().to_mongo_dict() for _ in range(n)]
        result = self.collection.insert_many(batch, ordered=False)
        return len(result.inserted_ids)

    def random_updates(self, n: int) -> int:
        sample = list(self.collection.aggregate([{"$sample": {"size": n}}]))
        for doc in sample:
            self.collection.update_one(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        "estado": random.choice(ESTADOS),
                        "updated_at": datetime.utcnow(),
                    },
                    "$inc": {"version": 1},
                },
            )
        return len(sample)
