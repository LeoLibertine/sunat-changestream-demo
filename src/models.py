"""Modelos Pydantic para el demo SUNAT.

- Contribuyente: representa un registro del Padrón.
- ChangeEvent: representa un evento de Change Stream simplificado.
- KafkaMessage: el payload que se envía al topic.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, List, Optional

from pydantic import BaseModel, Field, field_validator


class ObligacionTributaria(BaseModel):
    codigo: str
    periodo_desde: str


class RepresentanteLegal(BaseModel):
    dni: str
    nombre: str
    cargo: str


class Contribuyente(BaseModel):
    """Registro simulado del Padrón de Contribuyentes SUNAT."""

    ruc: str
    razon_social: str
    tipo_contribuyente: str = "JURIDICA"
    estado: str = "ACTIVO"
    condicion: str = "HABIDO"
    ubigeo: str
    direccion_fiscal: str
    actividad_economica: str
    regimen_tributario: str = "GENERAL"
    fecha_inscripcion: datetime
    fecha_inicio_actividades: datetime
    comprobantes_autorizados: List[str] = Field(default_factory=list)
    obligaciones_tributarias: List[ObligacionTributaria] = Field(default_factory=list)
    representantes_legales: List[RepresentanteLegal] = Field(default_factory=list)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    version: int = 1

    @field_validator("ruc")
    @classmethod
    def _ruc_valid(cls, v: str) -> str:
        if not (v.isdigit() and len(v) == 11):
            raise ValueError("RUC debe tener 11 dígitos numéricos")
        return v

    @field_validator("ubigeo")
    @classmethod
    def _ubigeo_valid(cls, v: str) -> str:
        if not (v.isdigit() and len(v) == 6):
            raise ValueError("Ubigeo debe tener 6 dígitos numéricos")
        return v

    def to_mongo_dict(self) -> dict:
        return self.model_dump(mode="python")

    @classmethod
    def from_mongo_doc(cls, doc: dict) -> "Contribuyente":
        return cls(**{k: v for k, v in doc.items() if k != "_id"})


class ChangeEvent(BaseModel):
    """Vista simplificada de un change event de MongoDB."""

    operation_type: str
    document_id: str
    cluster_time_seconds: Optional[int] = None
    full_document: Optional[dict] = None
    full_document_before_change: Optional[dict] = None
    update_description: Optional[dict] = None
    namespace: Optional[str] = None


class KafkaMessage(BaseModel):
    """Payload enviado a Kafka."""

    schema_version: int = 1
    source: str = "mongodb-change-stream"
    operation: str
    namespace: str
    document_id: str
    cluster_time: Optional[int] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    full_document: Optional[Any] = None
    full_document_before_change: Optional[Any] = None
    updated_fields: Optional[dict] = None
    removed_fields: Optional[List[str]] = None
