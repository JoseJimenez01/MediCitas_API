"""E2-6: una tarea fallida marca el DagRun como fallido y no ejecuta dependientes.

Se ejecuta en la imagen de Airflow:
    docker compose run --rm --no-deps --entrypoint python airflow \
        -m unittest discover -s /opt/medicitas/tests/unit -p 'test_dag_failure.py'
"""

from __future__ import annotations

import json
import subprocess
import unittest


class DagFailureTests(unittest.TestCase):
    def test_lote_inexistente_falla_en_validar_y_no_carga(self) -> None:
        conf = json.dumps({"batch_id": "lote_inexistente_para_prueba"})
        result = subprocess.run(
            [
                "airflow",
                "dags",
                "test",
                "medicitas_olap",
                "2026-12-05T00:00:00",
                "--conf",
                conf,
            ],
            capture_output=True,
            text=True,
            timeout=300,
        )
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("No hay manifiesto", output)
        self.assertIn("state=failed", output)
        self.assertNotIn("[DAG TEST] starting task_id=cargar", output)
        self.assertNotIn("[DAG TEST] starting task_id=verificar", output)


if __name__ == "__main__":
    unittest.main()
