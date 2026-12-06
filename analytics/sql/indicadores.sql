CREATE OR REPLACE TEMP VIEW periodo_evaluado AS
SELECT *
FROM medicitas_olap.v_citas
WHERE id_clinica = ${hivevar:clinica}
  AND mes_atencion >= date_format(DATE '${hivevar:desde}', 'yyyy-MM')
  AND mes_atencion <= date_format(date_sub(DATE '${hivevar:hasta}', 1), 'yyyy-MM')
  AND fecha_atencion >= DATE '${hivevar:desde}'
  AND fecha_atencion < DATE '${hivevar:hasta}';

SELECT fecha_atencion, estado, profesional, servicio, COUNT(*) AS citas, id_profesional, id_servicio
FROM periodo_evaluado
GROUP BY fecha_atencion, estado, id_profesional, profesional, id_servicio, servicio
ORDER BY fecha_atencion, estado, profesional, id_profesional, servicio, id_servicio;

SELECT profesional, servicio,
       100.0 * SUM(CASE WHEN estado = 'ausente' THEN 1 ELSE 0 END)
       / NULLIF(SUM(CASE WHEN estado IN ('atendida', 'ausente') THEN 1 ELSE 0 END), 0) AS ausentismo_pct,
       id_profesional, id_servicio
FROM periodo_evaluado
GROUP BY id_profesional, profesional, id_servicio, servicio
ORDER BY profesional, id_profesional, servicio, id_servicio;

SELECT profesional, servicio,
       100.0 * SUM(CASE WHEN estado = 'cancelada' THEN 1 ELSE 0 END)
       / NULLIF(SUM(CASE WHEN estado IN ('reservada', 'atendida', 'ausente', 'cancelada')
                         THEN 1 ELSE 0 END), 0) AS cancelacion_pct,
       id_profesional, id_servicio
FROM periodo_evaluado
GROUP BY id_profesional, profesional, id_servicio, servicio
ORDER BY profesional, id_profesional, servicio, id_servicio;

SELECT profesional, servicio,
       AVG(CASE WHEN estado <> 'reprogramada' THEN anticipacion_horas END) AS anticipacion_horas,
       id_profesional, id_servicio
FROM periodo_evaluado
GROUP BY id_profesional, profesional, id_servicio, servicio
ORDER BY profesional, id_profesional, servicio, id_servicio;

SELECT lote, actualizado_utc FROM medicitas_olap.v_ultima_carga;
