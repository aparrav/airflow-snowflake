"""
## Tipos de cambio → capa plata (Snowflake)

Ejecuta include/sql/silver_tipos_cambio.sql, que construye la tabla
TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO a partir de los JSON crudos de bronce:
- una fila por (fecha, moneda_base, moneda),
- solo tasas numéricas y mayores que cero,
- sin duplicados: se conserva la extracción más reciente de cada dato.

**Cuándo corre:** sin horario fijo. Se ejecuta cuando bronce publica datos
nuevos (Asset "tipos_cambio_bronce"). Al terminar, publica el Asset
"tipos_cambio_plata", que dispara la capa oro.
"""

from pathlib import Path                      # para manejar rutas de archivos

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook  # cliente de Snowflake para Airflow
from airflow.sdk import Asset, dag, task      # decoradores de Airflow 3 y Assets
from pendulum import datetime                 # fechas con zona horaria

ARCHIVO_SQL_PLATA = Path("/usr/local/airflow/include/sql/silver_tipos_cambio.sql")
SNOWFLAKE_CONN_ID = "snowflake_default"       # conexión definida en el .env
TABLA_PLATA = "TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO"


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),
    schedule=[Asset("tipos_cambio_bronce")],  # sin horario: corre cuando bronce publica datos nuevos
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "arnoldo", "retries": 2},
    tags=["tipos_cambio", "plata"],
)
def tipos_cambio_plata():

    @task(outlets=[Asset("tipos_cambio_plata")])  # al terminar, avisa a oro que plata tiene datos nuevos
    def construir_plata_snowflake() -> int:
        """
        Ejecuta el SQL de plata en Snowflake y devuelve cuántas filas quedaron.
        Toda la lógica vive en el archivo .sql: Snowflake transforma, Airflow orquesta.
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)   # usa la conexión del .env
        hook.run(ARCHIVO_SQL_PLATA.read_text(encoding="utf-8"))      # ejecuta el SQL en Snowflake

        total = hook.get_first(f"SELECT COUNT(*) FROM {TABLA_PLATA}")[0]
        print(f"Tabla de plata: {total} filas en {TABLA_PLATA}")
        return total

    construir_plata_snowflake()


tipos_cambio_plata()
