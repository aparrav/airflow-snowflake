"""
Pruebas del pipeline de tipos de cambio (bronce → plata → oro).

Complementan las pruebas genéricas de test_dag_example.py con reglas
propias de este proyecto. Se ejecutan con:  astro dev pytest

Cada prueba es una función que empieza con "test_". Dentro, "assert"
verifica una condición: si es falsa, la prueba falla y muestra el mensaje.
"""

import re                                     # expresiones regulares: para buscar nombres de archivos .sql
from pathlib import Path                      # para manejar rutas de archivos

import pytest                                 # framework de pruebas de Python
from airflow.models import DagBag             # carga todos los DAGs de la carpeta dags/, igual que Airflow

# Rutas del proyecto, calculadas desde este archivo:
# tests/dags/test_pipeline.py → parents[2] es la raíz del proyecto
RAIZ_PROYECTO = Path(__file__).resolve().parents[2]
CARPETA_DAGS = RAIZ_PROYECTO / "dags"
CARPETA_SQL = RAIZ_PROYECTO / "include" / "sql"

# Los tres DAGs que forman el pipeline
DAGS_DEL_PIPELINE = {"indicadores_bronce", "tipos_cambio_plata", "tipos_cambio_oro"}


@pytest.fixture(scope="module")
def dagbag():
    """
    Carga los DAGs UNA sola vez y los comparte con todas las pruebas del archivo.
    Un "fixture" es un recurso preparado que pytest entrega a cada prueba que lo pide como argumento.
    """
    return DagBag(dag_folder=str(CARPETA_DAGS), include_examples=False)


def test_existen_los_dags_del_pipeline(dagbag):
    """Los tres DAGs del pipeline deben cargarse. Si falta uno, la cadena de Assets se corta."""
    faltantes = DAGS_DEL_PIPELINE - set(dagbag.dag_ids)
    assert not faltantes, f"Faltan DAGs del pipeline: {faltantes}"


def test_archivos_sql_referenciados_existen():
    """
    Cada archivo .sql que mencionan los DAGs debe existir en include/sql.

    Esta prueba nace del incidente del PR #8: los DAGs de oro llegaron a
    producción sin sus archivos SQL. En tu PC funcionaba (los archivos
    existían en la carpeta), pero en GitHub no estaban. En GitHub Actions
    solo existen los archivos commiteados, así que esta prueba lo habría
    detectado en el PR, antes del merge.
    """
    referencias = set()
    for archivo_dag in CARPETA_DAGS.glob("*.py"):
        texto = archivo_dag.read_text(encoding="utf-8")
        # Busca palabras terminadas en .sql (por ejemplo, "gold_variacion_diaria.sql")
        referencias.update(re.findall(r"[\w\-]+\.sql", texto))

    assert referencias, "No se encontraron referencias a archivos .sql en los DAGs"

    faltantes = sorted(nombre for nombre in referencias if not (CARPETA_SQL / nombre).exists())
    assert not faltantes, f"Archivos SQL mencionados en los DAGs que no existen en include/sql: {faltantes}"


@pytest.mark.parametrize("dag_id", sorted(DAGS_DEL_PIPELINE))
def test_dueño_del_pipeline(dagbag, dag_id):
    """
    Cada DAG del pipeline debe tener dueño (owner) definido.
    parametrize ejecuta esta misma prueba una vez por cada DAG: aparecen como 3 pruebas separadas.
    """
    dag = dagbag.get_dag(dag_id)
    assert dag.default_args.get("owner") == "arnoldo", f"{dag_id} no tiene owner 'arnoldo'"


def test_orden_de_tareas_en_bronce(dagbag):
    """Bronce debe ejecutar en orden: extraer → guardar → cargar a Snowflake."""
    dag = dagbag.get_dag("indicadores_bronce")
    # downstream_task_ids = las tareas que vienen inmediatamente después
    assert dag.get_task("extraer_tipos_cambio").downstream_task_ids == {"guardar_bronce"}
    assert dag.get_task("guardar_bronce").downstream_task_ids == {"cargar_bronce_snowflake"}


def test_tareas_de_oro_en_paralelo(dagbag):
    """Las dos tareas de oro no deben depender entre sí: así Airflow las ejecuta en paralelo."""
    dag = dagbag.get_dag("tipos_cambio_oro")
    for task_id in ("construir_variacion_diaria", "construir_resumen_monedas"):
        # upstream_task_ids = las tareas que deben terminar antes; vacío = puede partir de inmediato
        assert not dag.get_task(task_id).upstream_task_ids, f"{task_id} no debería depender de otra tarea"