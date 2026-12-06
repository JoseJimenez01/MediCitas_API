"""Estructura del DAG orquestador (se ejecuta en la imagen de Airflow)."""

from __future__ import annotations

import unittest

from airflow.dag_processing.dagbag import DagBag


class DagStructureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.bag = DagBag("/opt/airflow/dags")

    def test_sin_errores_de_importacion(self) -> None:
        self.assertEqual(self.bag.import_errors, {})

    def test_tareas_y_dependencias(self) -> None:
        dag = self.bag.dags["medicitas_olap"]
        self.assertEqual(len(dag.tasks), 5)
        deps = {task.task_id: sorted(task.downstream_task_ids) for task in dag.tasks}
        self.assertEqual(
            deps,
            {
                "extraer": ["validar"],
                "validar": ["transformar_spark"],
                "transformar_spark": ["cargar"],
                "cargar": ["verificar"],
                "verificar": [],
            },
        )

    def test_parametros_y_controles_de_ejecucion(self) -> None:
        dag = self.bag.dags["medicitas_olap"]
        self.assertEqual(dag.max_active_runs, 1)
        self.assertFalse(dag.catchup)
        self.assertEqual(
            sorted(dag.params),
            ["batch_id", "modo", "periodo_desde", "periodo_hasta"],
        )
        task = dag.get_task("extraer")
        self.assertEqual(task.retries, 2)
        self.assertEqual(task.retry_delay.total_seconds(), 60)
        self.assertEqual(task.execution_timeout.total_seconds(), 1800)

    def test_reintentos_y_regla_de_fallo(self) -> None:
        dag = self.bag.dags["medicitas_olap"]
        for task in dag.tasks:
            self.assertEqual(task.retries, 2, task.task_id)
            self.assertEqual(task.retry_delay.total_seconds(), 60, task.task_id)
            self.assertEqual(task.execution_timeout.total_seconds(), 1800, task.task_id)
            self.assertEqual(task.trigger_rule, "all_success", task.task_id)

    def test_programacion_y_disparo_manual(self) -> None:
        dag = self.bag.dags["medicitas_olap"]
        self.assertEqual(type(dag.timetable).__name__, "CronTriggerTimetable")
        self.assertEqual(dag.timetable.expression, "0 * * * *")
        self.assertIn("batch_id", dag.params)
        self.assertIn("periodo_desde", dag.params)
        self.assertIn("periodo_hasta", dag.params)

    def test_verificar_escribe_metricas(self) -> None:
        dag = self.bag.dags["medicitas_olap"]
        code = dag.get_task("verificar").python_callable.__code__
        self.assertIn("write_run_metric", code.co_names)


if __name__ == "__main__":
    unittest.main()
