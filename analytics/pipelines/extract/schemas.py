"""Esquemas explicitos de extraccion OLTP -> Zona Cruda (E2-1, E2-3, E2-10).

Ningun esquema incluye PII de pacientes (sin id_paciente, identificacion,
nombre de paciente, telefono, correo, token_sub ni contenido de notas clinicas).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from config import SCHEMA_VERSION

FORBIDDEN_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "id_paciente",
        "identificacion",
        "telefono",
        "correo",
        "contenido",
        "token_sub",
        "fecha_nacimiento",
        "ip",
    }
)


@dataclass(frozen=True)
class EntityExtractionSpec:
    name: str
    view_name: str
    filename: str
    key_columns: tuple[str, ...]
    order_by: str
    arrow_schema: pa.Schema
    incremental: bool = False

    def columns(self) -> tuple[str, ...]:
        return tuple(field.name for field in self.arrow_schema)

    def to_manifest_schema(self) -> list[dict[str, Any]]:
        return [
            {
                "name": field.name,
                "type": str(field.type),
                "nullable": field.nullable,
            }
            for field in self.arrow_schema
        ]


CITAS_SCHEMA = pa.schema(
    [
        pa.field("id_clinica", pa.int32(), nullable=False),
        pa.field("id_cita", pa.int32(), nullable=False),
        pa.field("id_cita_origen", pa.int32(), nullable=True),
        pa.field("id_profesional", pa.int32(), nullable=False),
        pa.field("id_servicio", pa.int32(), nullable=False),
        pa.field("creada_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("hora_inicio_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("hora_fin_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("estado", pa.string(), nullable=False),
        pa.field("motivo_cancelada", pa.string(), nullable=True),
        pa.field("version", pa.int32(), nullable=False),
        pa.field("actualizada_en_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("cambio_seq", pa.int64(), nullable=False),
    ]
)

CLINICAS_SCHEMA = pa.schema(
    [
        pa.field("id_clinica", pa.int32(), nullable=False),
        pa.field("nombre", pa.string(), nullable=False),
        pa.field("identificador", pa.string(), nullable=False),
        pa.field("zona_horaria", pa.string(), nullable=False),
    ]
)

SERVICIOS_SCHEMA = pa.schema(
    [
        pa.field("id_clinica", pa.int32(), nullable=False),
        pa.field("id_servicio", pa.int32(), nullable=False),
        pa.field("id_especialidad", pa.int32(), nullable=False),
        pa.field("especialidad", pa.string(), nullable=False),
        pa.field("nombre", pa.string(), nullable=False),
        pa.field("duracion_min", pa.int32(), nullable=False),
    ]
)

PROFESIONALES_SCHEMA = pa.schema(
    [
        pa.field("id_clinica", pa.int32(), nullable=False),
        pa.field("id_profesional", pa.int32(), nullable=False),
        pa.field("nombre_profesional", pa.string(), nullable=False),
        pa.field("id_especialidad", pa.int32(), nullable=False),
        pa.field("especialidad", pa.string(), nullable=False),
        pa.field("activo", pa.bool_(), nullable=False),
        pa.field("actualizado_en_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

ENTITY_SPECS: tuple[EntityExtractionSpec, ...] = (
    EntityExtractionSpec(
        name="citas",
        view_name="v_olap_citas",
        filename="citas.parquet",
        key_columns=("id_clinica", "id_cita"),
        order_by="cambio_seq ASC",
        arrow_schema=CITAS_SCHEMA,
        incremental=True,
    ),
    EntityExtractionSpec(
        name="clinicas",
        view_name="v_olap_clinicas",
        filename="clinicas.parquet",
        key_columns=("id_clinica",),
        order_by="id_clinica ASC",
        arrow_schema=CLINICAS_SCHEMA,
        incremental=False,
    ),
    EntityExtractionSpec(
        name="servicios",
        view_name="v_olap_servicios",
        filename="servicios.parquet",
        key_columns=("id_clinica", "id_servicio"),
        order_by="id_clinica ASC, id_servicio ASC",
        arrow_schema=SERVICIOS_SCHEMA,
        incremental=False,
    ),
    EntityExtractionSpec(
        name="profesionales",
        view_name="v_olap_profesionales",
        filename="profesionales.parquet",
        key_columns=("id_clinica", "id_profesional"),
        order_by="id_clinica ASC, id_profesional ASC",
        arrow_schema=PROFESIONALES_SCHEMA,
        incremental=False,
    ),
)

ENTITY_SCHEMAS: dict[str, EntityExtractionSpec] = {spec.name: spec for spec in ENTITY_SPECS}


def assert_no_pii_columns(schema: pa.Schema) -> None:
    leaked = FORBIDDEN_PII_COLUMNS.intersection(field.name for field in schema)
    if leaked:
        raise ValueError(f"Esquema de extraccion contiene columnas PII prohibidas: {sorted(leaked)}")


for _spec in ENTITY_SPECS:
    assert_no_pii_columns(_spec.arrow_schema)
