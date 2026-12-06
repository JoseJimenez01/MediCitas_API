"""Conjunto pequeño de control reproducible y resultados esperados manuales (CA3–CA6, R7).

Representa:
- 3 clínicas (Central, Norte, Sur), 3 especialidades (General, Cardiologia, Pediatria),
  4 profesionales y 3 periodos mensuales (2026-09, 2026-10, 2026-11) más periodo vacío (2026-12).
- Todos los estados de cita (reservada, atendida, ausente, cancelada, reprogramada).
- Reprogramación con vínculo ``id_cita_origen`` y anticipación propia de la cita sucesora.
- Cambio de especialidad SCD tipo 2 en ``Dra. Ana`` (``General`` → ``Cardiologia``).
- Duplicado exacto, versión atrasada (v1 después de v2) y 2 registros inválidos para cuarentena.
- Casos de denominador nulo (sin atendidas/ausentes y solo reprogramadas) y periodo vacío.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from olap_fixtures import SCHEMAS

ZONA_CR = "America/Costa_Rica"


def utc(year: int, month: int, day: int, hour: int = 16, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def _cita_row(
    id_clinica: int,
    id_cita: int,
    *,
    id_profesional: int,
    id_servicio: int,
    creada: datetime,
    inicio: datetime,
    fin: datetime,
    estado: str,
    version: int,
    actualizada: datetime,
    cambio_seq: int,
    id_cita_origen: int | None = None,
    motivo_cancelada: str | None = None,
) -> dict[str, Any]:
    return {
        "id_clinica": id_clinica,
        "id_cita": id_cita,
        "id_cita_origen": id_cita_origen,
        "id_profesional": id_profesional,
        "id_servicio": id_servicio,
        "creada_utc": creada,
        "hora_inicio_utc": inicio,
        "hora_fin_utc": fin,
        "estado": estado,
        "motivo_cancelada": motivo_cancelada,
        "version": version,
        "actualizada_en_utc": actualizada,
        "cambio_seq": cambio_seq,
    }


def _clinicas() -> list[dict[str, Any]]:
    return [
        {"id_clinica": 1, "nombre": "Clinica Central", "identificador": "CEN-1", "zona_horaria": ZONA_CR},
        {"id_clinica": 2, "nombre": "Clinica Norte", "identificador": "NOR-2", "zona_horaria": ZONA_CR},
        {"id_clinica": 3, "nombre": "Clinica Sur", "identificador": "SUR-3", "zona_horaria": ZONA_CR},
    ]


def _servicios() -> list[dict[str, Any]]:
    return [
        {"id_clinica": 1, "id_servicio": 1, "id_especialidad": 1, "especialidad": "General", "nombre": "Consulta General", "duracion_min": 30},
        {"id_clinica": 1, "id_servicio": 2, "id_especialidad": 3, "especialidad": "Pediatria", "nombre": "Consulta Pediatria", "duracion_min": 30},
        {"id_clinica": 2, "id_servicio": 1, "id_especialidad": 1, "especialidad": "General", "nombre": "Consulta General", "duracion_min": 30},
        {"id_clinica": 3, "id_servicio": 1, "id_especialidad": 2, "especialidad": "Cardiologia", "nombre": "Consulta Cardiologia", "duracion_min": 30},
    ]


def _profesionales(*, ana_cardiologia: bool) -> list[dict[str, Any]]:
    return [
        {
            "id_clinica": 1,
            "id_profesional": 1,
            "nombre_profesional": "Dra. Ana",
            "id_especialidad": 2 if ana_cardiologia else 1,
            "especialidad": "Cardiologia" if ana_cardiologia else "General",
            "activo": True,
            "actualizado_en_utc": utc(2026, 10, 15, 12) if ana_cardiologia else utc(2026, 9, 1, 0),
        },
        {
            "id_clinica": 1,
            "id_profesional": 2,
            "nombre_profesional": "Dr. Luis",
            "id_especialidad": 3,
            "especialidad": "Pediatria",
            "activo": True,
            "actualizado_en_utc": utc(2026, 9, 1, 0),
        },
        {
            "id_clinica": 2,
            "id_profesional": 1,
            "nombre_profesional": "Dra. Sofia",
            "id_especialidad": 1,
            "especialidad": "General",
            "activo": True,
            "actualizado_en_utc": utc(2026, 9, 1, 0),
        },
        {
            "id_clinica": 3,
            "id_profesional": 1,
            "nombre_profesional": "Dr. Mario",
            "id_especialidad": 2,
            "especialidad": "Cardiologia",
            "activo": True,
            "actualizado_en_utc": utc(2026, 9, 1, 0),
        },
    ]


def _write_control_batch(
    base: Path,
    batch_id: str,
    *,
    mode: str,
    lower: int,
    upper: int,
    total_oltp: int,
    cutoff_ts: datetime,
    profesionales: list[dict[str, Any]],
    citas: list[dict[str, Any]],
) -> tuple[Path, dict[str, Any], str]:
    directory = base / "raw" / batch_id
    directory.mkdir(parents=True, exist_ok=True)
    rows = {
        "clinicas": _clinicas(),
        "profesionales": profesionales,
        "servicios": _servicios(),
        "citas": citas,
    }
    files: dict[str, Any] = {}
    schemas: dict[str, Any] = {}
    for entity, schema in SCHEMAS.items():
        table = pa.Table.from_pylist(rows[entity], schema=schema)
        path = directory / f"{entity}.parquet"
        pq.write_table(table, path)
        files[entity] = {
            "filename": path.name,
            "rows": table.num_rows,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        schemas[entity] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema
        ]

    manifest = {
        "batch_id": batch_id,
        "mode": mode,
        "status": "COMPLETE",
        "schema_version": "1.0.0",
        "window": {
            "from_cambio_seq": lower,
            "to_cambio_seq": upper,
            "cutoff_ts_utc": cutoff_ts.isoformat(),
        },
        "total_citas_in_oltp_at_cutoff": total_oltp,
        "row_counts": {entity: len(values) for entity, values in rows.items()},
        "files": files,
        "schemas": schemas,
    }
    manifest_path = directory / "_MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return directory, manifest, hashlib.sha256(manifest_path.read_bytes()).hexdigest()


def write_initial_control_batch(base: Path) -> tuple[Path, dict[str, Any], str]:
    """Lote 1 (inicial): 8 citas válidas en 3 clínicas y 3 meses."""
    citas = [
        # Clínica 1, 2026-10 (5 citas)
        _cita_row(
            1, 101, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 1, 16), inicio=utc(2026, 10, 2, 16), fin=utc(2026, 10, 2, 16, 30),
            estado="atendida", version=1, actualizada=utc(2026, 10, 2, 17), cambio_seq=1,
        ),
        _cita_row(
            1, 102, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 2, 16), inicio=utc(2026, 10, 4, 16), fin=utc(2026, 10, 4, 16, 30),
            estado="ausente", version=1, actualizada=utc(2026, 10, 4, 17), cambio_seq=2,
        ),
        _cita_row(
            1, 103, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 3, 16), inicio=utc(2026, 10, 5, 16), fin=utc(2026, 10, 5, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 10, 3, 16), cambio_seq=3,
        ),
        _cita_row(
            1, 104, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 4, 16), inicio=utc(2026, 10, 6, 16), fin=utc(2026, 10, 6, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 10, 4, 16), cambio_seq=4,
        ),
        _cita_row(
            1, 105, id_profesional=2, id_servicio=2,
            creada=utc(2026, 10, 5, 16), inicio=utc(2026, 10, 6, 16), fin=utc(2026, 10, 6, 16, 30),
            estado="atendida", version=1, actualizada=utc(2026, 10, 6, 17), cambio_seq=5,
        ),
        # Clínica 2, 2026-09 (2 citas: reservada + cancelada → ausentismo NULL)
        _cita_row(
            2, 201, id_profesional=1, id_servicio=1,
            creada=utc(2026, 9, 10, 16), inicio=utc(2026, 9, 11, 16), fin=utc(2026, 9, 11, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 9, 10, 16), cambio_seq=6,
        ),
        _cita_row(
            2, 202, id_profesional=1, id_servicio=1,
            creada=utc(2026, 9, 11, 16), inicio=utc(2026, 9, 13, 16), fin=utc(2026, 9, 13, 16, 30),
            estado="cancelada", version=1, actualizada=utc(2026, 9, 12, 16), cambio_seq=7,
            motivo_cancelada="Paciente no disponible",
        ),
        # Clínica 3, 2026-11 (1 cita reprogramada → ausentismo, cancelación y anticipación NULL)
        _cita_row(
            3, 301, id_profesional=1, id_servicio=1,
            creada=utc(2026, 11, 1, 16), inicio=utc(2026, 11, 2, 16), fin=utc(2026, 11, 2, 16, 30),
            estado="reprogramada", version=1, actualizada=utc(2026, 11, 1, 18), cambio_seq=8,
        ),
    ]
    return _write_control_batch(
        base,
        "ctrl_initial",
        mode="initial",
        lower=0,
        upper=10,
        total_oltp=8,
        cutoff_ts=utc(2026, 10, 10, 0),
        profesionales=_profesionales(ana_cardiologia=False),
        citas=citas,
    )


def write_incremental_control_batch(base: Path) -> tuple[Path, dict[str, Any], str]:
    """Lote 2 (incremental): cambio SCD2, cancelación, reprogramación, duplicado, versión atrasada y 2 inválidos."""
    cita_103_v2 = _cita_row(
        1, 103, id_profesional=1, id_servicio=1,
        creada=utc(2026, 10, 3, 16), inicio=utc(2026, 10, 5, 16), fin=utc(2026, 10, 5, 16, 30),
        estado="cancelada", version=2, actualizada=utc(2026, 10, 16, 10), cambio_seq=11,
        motivo_cancelada="Cancelada por paciente",
    )
    citas = [
        # Actualización de estado (v2) + duplicado exacto + versión atrasada (v1)
        cita_103_v2,
        dict(cita_103_v2),
        _cita_row(
            1, 103, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 3, 16), inicio=utc(2026, 10, 5, 16), fin=utc(2026, 10, 5, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 10, 3, 16), cambio_seq=12,
        ),
        # Reprogramación: 104 pasa a reprogramada (v2) y nace 106 (sucesora, post-cambio SCD2, 96h)
        _cita_row(
            1, 104, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 4, 16), inicio=utc(2026, 10, 6, 16), fin=utc(2026, 10, 6, 16, 30),
            estado="reprogramada", version=2, actualizada=utc(2026, 10, 16, 16), cambio_seq=13,
        ),
        _cita_row(
            1, 106, id_profesional=1, id_servicio=1, id_cita_origen=104,
            creada=utc(2026, 10, 16, 16), inicio=utc(2026, 10, 20, 16), fin=utc(2026, 10, 20, 16, 30),
            estado="atendida", version=1, actualizada=utc(2026, 10, 20, 17), cambio_seq=14,
        ),
        # Nueva cita en 2026-11 para Clínica 1 (toca una 2da partición para probar fail_after=1)
        _cita_row(
            1, 107, id_profesional=1, id_servicio=1,
            creada=utc(2026, 11, 1, 16), inicio=utc(2026, 11, 3, 16), fin=utc(2026, 11, 3, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 11, 1, 16), cambio_seq=15,
        ),
        # Nueva cita en 2026-10 para Clínica 2
        _cita_row(
            2, 203, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 10, 16), inicio=utc(2026, 10, 11, 16), fin=utc(2026, 10, 11, 16, 30),
            estado="atendida", version=1, actualizada=utc(2026, 10, 11, 17), cambio_seq=16,
        ),
        # 2 registros inválidos para cuarentena (estado inexistente + FK profesional inexistente)
        _cita_row(
            1, 198, id_profesional=1, id_servicio=1,
            creada=utc(2026, 10, 17, 16), inicio=utc(2026, 10, 18, 16), fin=utc(2026, 10, 18, 16, 30),
            estado="estado_invalido", version=1, actualizada=utc(2026, 10, 17, 16), cambio_seq=17,
        ),
        _cita_row(
            1, 199, id_profesional=999, id_servicio=1,
            creada=utc(2026, 10, 17, 16), inicio=utc(2026, 10, 18, 16), fin=utc(2026, 10, 18, 16, 30),
            estado="reservada", version=1, actualizada=utc(2026, 10, 17, 16), cambio_seq=18,
        ),
    ]
    return _write_control_batch(
        base,
        "ctrl_inc_1",
        mode="incremental",
        lower=10,
        upper=25,
        total_oltp=13,  # 8 iniciales + 3 nuevas válidas + 2 inválidas retenidas en cuarentena
        cutoff_ts=utc(2026, 11, 5, 0),
        profesionales=_profesionales(ana_cardiologia=True),
        citas=citas,
    )


# Resultados esperados calculados manualmente de forma independiente (CA6):
EXPECTED_INDICATORS = {
    # Clínica 1, 2026-10: 6 citas (atendida=3, ausente=1, cancelada=1, reprogramada=1)
    # ausentismo = 100 * 1 / (3 + 1) = 25.0
    # cancelacion = 100 * 1 / (0 + 3 + 1 + 1) = 20.0
    # anticipacion = (24 + 48 + 48 + 24 + 96) / 5 = 48.0
    ("clinica1_2026_10", 1, "2026-10-01", "2026-11-01"): {
        "total": 6,
        "por_estado": {"atendida": 3, "ausente": 1, "cancelada": 1, "reprogramada": 1},
        "ausentismo_pct": 25.0,
        "cancelacion_pct": 20.0,
        "anticipacion_horas": 48.0,
    },
    # Clínica 2, 2026-09: 2 citas (reservada=1 [24h], cancelada=1 [48h]) → ausentismo NULL
    ("clinica2_2026_09", 2, "2026-09-01", "2026-10-01"): {
        "total": 2,
        "por_estado": {"reservada": 1, "cancelada": 1},
        "ausentismo_pct": None,
        "cancelacion_pct": 50.0,
        "anticipacion_horas": 36.0,
    },
    # Clínica 3, 2026-11: 1 cita (reprogramada=1) → los 3 indicadores derivados son NULL
    ("clinica3_2026_11", 3, "2026-11-01", "2026-12-01"): {
        "total": 1,
        "por_estado": {"reprogramada": 1},
        "ausentismo_pct": None,
        "cancelacion_pct": None,
        "anticipacion_horas": None,
    },
    # Periodo vacío: Clínica 1, 2026-12 → 0 citas y todos los indicadores NULL
    ("clinica1_vacio_2026_12", 1, "2026-12-01", "2027-01-01"): {
        "total": 0,
        "por_estado": {},
        "ausentismo_pct": None,
        "cancelacion_pct": None,
        "anticipacion_horas": None,
    },
}
