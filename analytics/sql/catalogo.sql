CREATE DATABASE IF NOT EXISTS medicitas_olap LOCATION '__CATALOG_ROOT__';

CREATE TABLE IF NOT EXISTS medicitas_olap.dim_clinica (
    clinica_sk STRING,
    id_clinica INT,
    clinica STRING,
    identificador STRING,
    zona_horaria STRING
) USING PARQUET LOCATION '__SNAPSHOT_ROOT__/dim_clinica';

CREATE TABLE IF NOT EXISTS medicitas_olap.dim_profesional (
    profesional_sk STRING,
    id_clinica INT,
    id_profesional INT,
    profesional STRING,
    id_especialidad INT,
    especialidad STRING,
    activo BOOLEAN,
    actualizado_utc TIMESTAMP,
    version_dim INT,
    vigente_desde TIMESTAMP,
    vigente_hasta TIMESTAMP,
    es_actual BOOLEAN
) USING PARQUET LOCATION '__SNAPSHOT_ROOT__/dim_profesional';

CREATE TABLE IF NOT EXISTS medicitas_olap.dim_servicio (
    servicio_sk STRING,
    id_clinica INT,
    id_servicio INT,
    servicio STRING,
    id_especialidad INT,
    especialidad STRING,
    duracion_min INT
) USING PARQUET LOCATION '__SNAPSHOT_ROOT__/dim_servicio';

CREATE TABLE IF NOT EXISTS medicitas_olap.dim_fecha (
    fecha_sk INT,
    fecha DATE,
    anio INT,
    mes INT,
    dia INT
) USING PARQUET LOCATION '__SNAPSHOT_ROOT__/dim_fecha';

CREATE TABLE IF NOT EXISTS medicitas_olap.fact_cita (
    id_clinica INT,
    id_cita INT,
    id_cita_origen INT,
    version INT,
    cambio_seq BIGINT,
    clinica_sk STRING,
    profesional_sk STRING,
    servicio_sk STRING,
    fecha_creacion_sk INT,
    fecha_atencion_sk INT,
    creada_utc TIMESTAMP,
    programada_utc TIMESTAMP,
    fin_programado_utc TIMESTAMP,
    actualizada_utc TIMESTAMP,
    estado STRING,
    anticipacion_horas DOUBLE,
    mes_atencion STRING
) USING PARQUET PARTITIONED BY (mes_atencion) LOCATION '__SNAPSHOT_ROOT__/fact_cita';

CREATE TABLE IF NOT EXISTS medicitas_olap.ultima_carga (
    lote STRING,
    actualizado_utc TIMESTAMP
) USING PARQUET LOCATION '__SNAPSHOT_ROOT__/ultima_carga';

MSCK REPAIR TABLE medicitas_olap.fact_cita;

CREATE OR REPLACE VIEW medicitas_olap.v_citas AS
SELECT f.id_clinica, c.clinica, f.id_cita, f.id_cita_origen, f.version, f.estado,
       d.fecha AS fecha_atencion, f.mes_atencion, p.profesional, p.especialidad, s.servicio,
       f.anticipacion_horas, p.id_profesional, s.id_servicio,
       concat(c.clinica, ' [', f.id_clinica, ']') AS clinica_etiqueta,
       concat(p.profesional, ' [', f.id_clinica, ':', p.id_profesional, ']') AS profesional_etiqueta
FROM medicitas_olap.fact_cita f
JOIN medicitas_olap.dim_clinica c ON f.clinica_sk = c.clinica_sk
JOIN medicitas_olap.dim_profesional p ON f.profesional_sk = p.profesional_sk
JOIN medicitas_olap.dim_servicio s ON f.servicio_sk = s.servicio_sk
JOIN medicitas_olap.dim_fecha d ON f.fecha_atencion_sk = d.fecha_sk;

CREATE OR REPLACE VIEW medicitas_olap.v_ultima_carga AS
SELECT lote, date_format(actualizado_utc, 'yyyy-MM-dd HH:mm:ss') AS actualizado_utc
FROM medicitas_olap.ultima_carga;
