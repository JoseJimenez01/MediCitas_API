-- =====================================================================
-- MediCitas - Etapa 2 (E2-1, E2-2, E2-3, E2-10)
-- Soporte OLTP para extraccion incremental confiable y sin PII.
--
-- Script idempotente: puede ejecutarse sobre una base nueva o existente
-- sin alterar contratos ni pruebas de la Etapa 1.
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. E2-1 / E2-2: Version monotónica por cita, marca de actualizacion
--    y secuencia global de cambios mantenidas en la misma transaccion.
-- ---------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS seq_cita_cambio AS BIGINT START WITH 1 INCREMENT BY 1;

ALTER TABLE cita ADD COLUMN IF NOT EXISTS version INT;
ALTER TABLE cita ADD COLUMN IF NOT EXISTS actualizada_en TIMESTAMPTZ;
ALTER TABLE cita ADD COLUMN IF NOT EXISTS cambio_seq BIGINT;

-- Rellenar filas existentes (si se ejecuta sobre volumen previo o tras 002-seed.sql).
-- Se desactiva temporalmente trg_cita_before_update solo durante el backfill unico
-- porque las citas sembradas en estado final (atendida/ausente/cancelada/reprogramada)
-- rechazan UPDATE normal por RF13.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM cita
        WHERE version IS NULL OR actualizada_en IS NULL OR cambio_seq IS NULL
    ) THEN
        ALTER TABLE cita DISABLE TRIGGER trg_cita_before_update;
        WITH ordered AS (
            SELECT id_clinica, id,
                   COALESCE(version, 1)                 AS v_ver,
                   COALESCE(actualizada_en, creada, now()) AS v_ts,
                   COALESCE(cambio_seq, nextval('seq_cita_cambio')) AS v_seq
            FROM cita
            WHERE version IS NULL OR actualizada_en IS NULL OR cambio_seq IS NULL
            ORDER BY creada, id_clinica, id
        )
        UPDATE cita c
        SET version        = o.v_ver,
            actualizada_en = o.v_ts,
            cambio_seq     = o.v_seq
        FROM ordered o
        WHERE c.id_clinica = o.id_clinica AND c.id = o.id;
        ALTER TABLE cita ENABLE TRIGGER trg_cita_before_update;
    END IF;
END
$$;

ALTER TABLE cita ALTER COLUMN version SET DEFAULT 1;
ALTER TABLE cita ALTER COLUMN version SET NOT NULL;
ALTER TABLE cita ALTER COLUMN actualizada_en SET DEFAULT now();
ALTER TABLE cita ALTER COLUMN actualizada_en SET NOT NULL;
ALTER TABLE cita ALTER COLUMN cambio_seq SET DEFAULT nextval('seq_cita_cambio');
ALTER TABLE cita ALTER COLUMN cambio_seq SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'ck_cita_version_positiva' AND conrelid = 'cita'::regclass
    ) THEN
        ALTER TABLE cita ADD CONSTRAINT ck_cita_version_positiva CHECK (version >= 1);
    END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_cita_cambio_seq ON cita (cambio_seq);
CREATE INDEX IF NOT EXISTS ix_cita_actualizada_cambio ON cita (actualizada_en, cambio_seq);

-- Marca de actualizacion en profesional (soporte para extraccion de dimensiones / SCD2)
ALTER TABLE profesional ADD COLUMN IF NOT EXISTS actualizado_en TIMESTAMPTZ;
UPDATE profesional SET actualizado_en = COALESCE(actualizado_en, now()) WHERE actualizado_en IS NULL;
ALTER TABLE profesional ALTER COLUMN actualizado_en SET DEFAULT now();
ALTER TABLE profesional ALTER COLUMN actualizado_en SET NOT NULL;

CREATE OR REPLACE FUNCTION fn_profesional_before_update() RETURNS TRIGGER
LANGUAGE plpgsql AS
$$
BEGIN
    NEW.actualizado_en := now();
    RETURN NEW;
END
$$;

DROP TRIGGER IF EXISTS trg_profesional_before_update ON profesional;
CREATE TRIGGER trg_profesional_before_update
    BEFORE UPDATE ON profesional
    FOR EACH ROW EXECUTE FUNCTION fn_profesional_before_update();

-- ---------------------------------------------------------------------
-- 2. Actualizar triggers de cita para mantener version, actualizada_en
--    y cambio_seq dentro de la misma transaccion de negocio, e impedir
--    el borrado fisico de citas (E2-1).
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_cita_before_insert() RETURNS TRIGGER
LANGUAGE plpgsql AS
$$
DECLARE
    v_duracion   INT;
    v_zona       VARCHAR(32);
    v_inicio_loc TIMESTAMP;
    v_fin_loc    TIMESTAMP;
    v_estado_ori estado_cita;
BEGIN
    IF NEW.estado <> 'reservada' THEN
        RAISE EXCEPTION 'Toda cita nace en estado reservada' USING ERRCODE = 'check_violation';
    END IF;

    -- RF9: no se reservan citas en el pasado
    IF NEW.hora_inicio <= now() THEN
        RAISE EXCEPTION 'No se puede reservar una cita en el pasado' USING ERRCODE = 'check_violation';
    END IF;

    -- I4: la duracion la determina el servicio
    SELECT s.duracion_min INTO v_duracion
    FROM servicio s
    WHERE s.id_clinica = NEW.id_clinica AND s.id = NEW.id_servicio;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Servicio % inexistente en la clinica', NEW.id_servicio
            USING ERRCODE = 'foreign_key_violation';
    END IF;
    NEW.hora_fin := NEW.hora_inicio + make_interval(mins => v_duracion);

    -- RF4: el profesional debe estar habilitado para el servicio
    IF NOT EXISTS (
        SELECT 1 FROM profesional_x_servicio p
        WHERE p.id_clinica = NEW.id_clinica
          AND p.id_profesional = NEW.id_profesional
          AND p.id_servicio = NEW.id_servicio
    ) THEN
        RAISE EXCEPTION 'El profesional % no esta habilitado para el servicio %',
            NEW.id_profesional, NEW.id_servicio USING ERRCODE = 'check_violation';
    END IF;

    -- I3 (parte 1): la cita cae completa dentro de un bloque del horario (hora local de la clinica)
    SELECT c.zona_horaria INTO v_zona FROM clinica c WHERE c.id = NEW.id_clinica;
    v_inicio_loc := NEW.hora_inicio AT TIME ZONE v_zona;
    v_fin_loc    := NEW.hora_fin    AT TIME ZONE v_zona;
    IF v_inicio_loc::DATE <> v_fin_loc::DATE OR NOT EXISTS (
        SELECT 1 FROM horario_atencion h
        WHERE h.id_clinica = NEW.id_clinica
          AND h.id_profesional = NEW.id_profesional
          AND h.dia = EXTRACT(ISODOW FROM v_inicio_loc)::INT
          AND h.hora_inicio <= v_inicio_loc::TIME
          AND h.hora_fin    >= v_fin_loc::TIME
    ) THEN
        RAISE EXCEPTION 'La cita queda fuera del horario de atencion del profesional'
            USING ERRCODE = 'check_violation';
    END IF;

    -- I3 (parte 2): la cita no se solapa con bloqueos del profesional
    IF EXISTS (
        SELECT 1 FROM bloqueo_agenda b
        WHERE b.id_clinica = NEW.id_clinica
          AND b.id_profesional = NEW.id_profesional
          AND (b.id_servicio IS NULL OR b.id_servicio = NEW.id_servicio)
          AND tstzrange(b.hora_inicio, b.hora_fin) && tstzrange(NEW.hora_inicio, NEW.hora_fin)
    ) THEN
        RAISE EXCEPTION 'El espacio solicitado esta bloqueado en la agenda del profesional'
            USING ERRCODE = 'check_violation';
    END IF;

    -- RF10: una cita con origen solo puede crearse cuando el origen ya esta reprogramado
    IF NEW.id_cita_origen IS NOT NULL THEN
        SELECT o.estado INTO v_estado_ori
        FROM cita o WHERE o.id_clinica = NEW.id_clinica AND o.id = NEW.id_cita_origen;
        IF v_estado_ori IS DISTINCT FROM 'reprogramada' THEN
            RAISE EXCEPTION 'La cita de origen debe estar en estado reprogramada'
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;

    -- E2-1 / E2-2: inicializar version monotónica y secuencia de cambio en la misma transaccion
    NEW.version        := 1;
    NEW.actualizada_en := COALESCE(NEW.creada, now());
    NEW.cambio_seq     := nextval('seq_cita_cambio');

    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION fn_cita_before_update() RETURNS TRIGGER
LANGUAGE plpgsql AS
$$
BEGIN
    IF ROW(NEW.id_clinica, NEW.id, NEW.id_cita_origen, NEW.id_paciente, NEW.id_profesional,
           NEW.id_servicio, NEW.hora_inicio, NEW.hora_fin, NEW.creada)
       IS DISTINCT FROM
       ROW(OLD.id_clinica, OLD.id, OLD.id_cita_origen, OLD.id_paciente, OLD.id_profesional,
           OLD.id_servicio, OLD.hora_inicio, OLD.hora_fin, OLD.creada) THEN
        RAISE EXCEPTION 'Los datos de la cita no se modifican; para moverla se reprograma'
            USING ERRCODE = 'check_violation';
    END IF;

    -- RF13: los estados finales no admiten salida ni cambios
    IF OLD.estado <> 'reservada' THEN
        RAISE EXCEPTION 'La cita % esta en estado final (%) y no admite cambios', OLD.id, OLD.estado
            USING ERRCODE = 'check_violation';
    END IF;

    -- RF12: atendida o ausente solo una vez pasada la hora de inicio
    IF NEW.estado IN ('atendida', 'ausente') AND now() < OLD.hora_inicio THEN
        RAISE EXCEPTION 'No se puede registrar el desenlace antes de la hora de inicio'
            USING ERRCODE = 'check_violation';
    END IF;

    -- E2-1 / E2-2: incrementar version y avanzar secuencia global de cambios en la misma transaccion
    NEW.version        := OLD.version + 1;
    NEW.actualizada_en := now();
    NEW.cambio_seq     := nextval('seq_cita_cambio');

    RETURN NEW;
END
$$;

-- E2-1: prohibir borrado fisico de citas (cancelaciones y reprogramaciones se representan por estado)
CREATE OR REPLACE FUNCTION fn_cita_sin_borrado() RETURNS TRIGGER
LANGUAGE plpgsql AS
$$
BEGIN
    RAISE EXCEPTION 'cita no admite borrado fisico (% no permitido); use estados cancelada o reprogramada', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END
$$;

DROP TRIGGER IF EXISTS trg_cita_sin_borrado ON cita;
CREATE TRIGGER trg_cita_sin_borrado
    BEFORE DELETE ON cita
    FOR EACH ROW EXECUTE FUNCTION fn_cita_sin_borrado();

-- Permitir a los roles transaccionales avanzar seq_cita_cambio al insertar/actualizar citas
GRANT USAGE, SELECT ON SEQUENCE seq_cita_cambio TO app_admin_clinica, app_recepcion, app_profesional;

-- ---------------------------------------------------------------------
-- 3. E2-1 / E2-10: Rol de extraccion OLAP con privilegios minimos y
--    vistas analiticas estrictamente SIN PII (sin paciente, notas,
--    identificaciones, telefonos, correos ni token_sub).
-- ---------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_olap_extractor') THEN
        CREATE ROLE app_olap_extractor NOLOGIN;
    END IF;
END
$$;

CREATE OR REPLACE VIEW v_olap_citas AS
SELECT
    c.id_clinica,
    c.id               AS id_cita,
    c.id_cita_origen,
    c.id_profesional,
    c.id_servicio,
    c.creada           AS creada_utc,
    c.hora_inicio      AS hora_inicio_utc,
    c.hora_fin         AS hora_fin_utc,
    c.estado::TEXT     AS estado,
    c.motivo_cancelada,
    c.version,
    c.actualizada_en   AS actualizada_en_utc,
    c.cambio_seq
FROM cita c;

CREATE OR REPLACE VIEW v_olap_clinicas AS
SELECT
    cl.id AS id_clinica,
    cl.nombre,
    cl.identificador,
    cl.zona_horaria
FROM clinica cl;

CREATE OR REPLACE VIEW v_olap_servicios AS
SELECT
    s.id_clinica,
    s.id           AS id_servicio,
    s.id_especialidad,
    e.nombre       AS especialidad,
    s.nombre,
    s.duracion_min
FROM servicio s
JOIN especialidad e ON e.id = s.id_especialidad;

CREATE OR REPLACE VIEW v_olap_profesionales AS
SELECT
    p.id_clinica,
    p.id               AS id_profesional,
    u.nombre_usuario   AS nombre_profesional,
    p.id_especialidad,
    e.nombre           AS especialidad,
    u.activo,
    p.actualizado_en   AS actualizado_en_utc
FROM profesional p
JOIN usuario u      ON u.id_clinica = p.id_clinica AND u.id = p.id_usuario
JOIN especialidad e ON e.id = p.id_especialidad;

-- E2-2: Funcion de corte consistente para extraccion incremental.
-- Adquiere brevemente LOCK TABLE cita IN SHARE MODE dentro de la transaccion
-- del extractor, esperando a que confirmen o reviertan las escrituras en vuelo
-- y evitando huecos por commits tardios o empates de marcas temporales.
CREATE OR REPLACE FUNCTION fn_olap_corte_citas(
    OUT cutoff_seq  BIGINT,
    OUT cutoff_ts   TIMESTAMPTZ,
    OUT total_citas BIGINT
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
BEGIN
    LOCK TABLE cita IN SHARE MODE;
    SELECT COALESCE(MAX(c.cambio_seq), 0), now(), COUNT(*)
    INTO cutoff_seq, cutoff_ts, total_citas
    FROM cita c;
END
$$;

-- Privilegios minimos estrictos para app_olap_extractor:
-- SOLO lectura en las 4 vistas sin PII y ejecucion de fn_olap_corte_citas.
-- CERO acceso directo a tablas base (especialmente paciente, nota_clinica, registro_auditoria).
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM app_olap_extractor;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM app_olap_extractor;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM app_olap_extractor;
REVOKE ALL ON ALL PROCEDURES IN SCHEMA public FROM app_olap_extractor;

GRANT USAGE ON SCHEMA public TO app_olap_extractor;
GRANT SELECT ON v_olap_citas, v_olap_clinicas, v_olap_servicios, v_olap_profesionales TO app_olap_extractor;
REVOKE ALL ON FUNCTION fn_olap_corte_citas() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION fn_olap_corte_citas() TO app_olap_extractor;
