"""
## Tipos de cambio → capa oro (Snowflake)

Construye tablas listas para el negocio a partir de TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO:
- GOLD.VARIACION_DIARIA (include/sql/gold_variacion_diaria.sql):
  tasa, tasa anterior y variación porcentual por moneda y fecha.
- GOLD.RESUMEN_MONEDAS (include/sql/gold_resumen_monedas.sql):
  estadísticas del período por moneda.

**Cuándo corre:** sin horario fijo. Se ejecuta cuando plata publica datos
nuevos (Asset "tipos_cambio_plata"). Las dos tareas son independientes,
así que Airflow las ejecuta en paralelo.
"""

from pathlib import Path                      # para manejar rutas de archivos

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook  # cliente de Snowflake para Airflow
from airflow.sdk import Asset, dag, task      # decoradores de Airflow 3 y Assets
from pendulum import datetime                 # fechas con zona horaria

CARPETA_SQL = Path("/usr/local/airflow/include/sql")
SNOWFLAKE_CONN_ID = "snowflake_default"       # conexión definida en el .env


def ejecutar_sql_y_contar(nombre_archivo: str, tabla: str) -> int:
    """
    Ejecuta un archivo SQL de la capa oro y devuelve cuántas filas tiene la tabla resultante.
    Las dos tareas del DAG usan esta misma función: así no se repite código.
    """
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)            # usa la conexión del .env
    hook.run((CARPETA_SQL / nombre_archivo).read_text(encoding="utf-8"))  # ejecuta el SQL en Snowflake

    total = hook.get_first(f"SELECT COUNT(*) FROM {tabla}")[0]
    print(f"{tabla}: {total} filas")
    return total


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),
    schedule=[Asset("tipos_cambio_plata")],   # sin horario: corre cuando plata publica datos nuevos
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "arnoldo", "retries": 2},
    tags=["tipos_cambio", "oro"],
)
def tipos_cambio_oro():

    @task
    def construir_variacion_diaria() -> int:
        """Tabla oro 1: variación porcentual diaria por moneda (LAG)."""
        return ejecutar_sql_y_contar("gold_variacion_diaria.sql", "TIPOS_CAMBIO.GOLD.VARIACION_DIARIA")

    @task
    def construir_resumen_monedas() -> int:
        """Tabla oro 2: estadísticas del período por moneda (GROUP BY y MAX_BY)."""
        return ejecutar_sql_y_contar("gold_resumen_monedas.sql", "TIPOS_CAMBIO.GOLD.RESUMEN_MONEDAS")

    # Sin dependencias entre ellas: Airflow las ejecuta en paralelo
    construir_variacion_diaria()
    construir_resumen_monedas()


tipos_cambio_oro()
