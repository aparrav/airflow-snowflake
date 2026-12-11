"""
## Tipos de cambio → capa bronce

Extrae tipos de cambio diarios del dólar (USD) desde la API pública Frankfurter
(datos del Banco Central Europeo, sin credenciales) y los deja en la capa bronce:

1. Guarda la respuesta sin transformar como JSON en include/bronce/ (respaldo local).
2. Carga los JSON a Snowflake, en la tabla TIPOS_CAMBIO.BRONZE.TIPOS_CAMBIO_RAW,
   en una columna VARIANT (el tipo de Snowflake para JSON).

Al terminar la carga publica el Asset "tipos_cambio_bronce", que dispara la capa plata.
"""

import json                                   # para escribir el archivo JSON
from datetime import datetime as dt, timezone # para marcar la hora de extracción
from pathlib import Path                      # para manejar rutas de archivos

import requests                               # para llamar a la API
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook  # cliente de Snowflake para Airflow
from airflow.sdk import Asset, dag, task      # decoradores de Airflow 3 y Assets
from pendulum import datetime                 # fechas con zona horaria

# Constantes del pipeline: para cambiar monedas, solo editas esta lista
API_URL = "https://api.frankfurter.dev/v1/latest"
MONEDA_BASE = "USD"
MONEDAS = ["EUR", "GBP", "JPY", "BRL", "MXN"]

# Ruta DENTRO del contenedor; Astro la sincroniza con la carpeta include/ de tu Windows
CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")

# Conexión definida en el .env (AIRFLOW_CONN_SNOWFLAKE_DEFAULT)
SNOWFLAKE_CONN_ID = "snowflake_default"
TABLA_BRONCE = "TIPOS_CAMBIO.BRONZE.TIPOS_CAMBIO_RAW"   # nombre completo: base.esquema.tabla

# La tabla se crea solo si no existe: el DAG puede correr siempre sin errores.
# - datos:          el JSON completo, tal cual llegó (VARIANT)
# - archivo_origen: de qué archivo salió (trazabilidad y clave para no duplicar)
# - cargado_en:     cuándo se cargó a Snowflake (lo pone Snowflake automáticamente)
SQL_CREAR_TABLA = f"""
    CREATE TABLE IF NOT EXISTS {TABLA_BRONCE} (
        datos          VARIANT,
        archivo_origen VARCHAR,
        cargado_en     TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
    )
"""

# Borrar e insertar por archivo: si un archivo ya se cargó, se reemplaza en vez de duplicarse.
# %(archivo)s y %(datos)s son parámetros: el conector los reemplaza de forma segura.
SQL_BORRAR_ARCHIVO = f"DELETE FROM {TABLA_BRONCE} WHERE archivo_origen = %(archivo)s"
SQL_INSERTAR_ARCHIVO = f"""
    INSERT INTO {TABLA_BRONCE} (datos, archivo_origen)
    SELECT PARSE_JSON(%(datos)s), %(archivo)s      -- PARSE_JSON convierte el texto en VARIANT
"""


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),  # fecha de inicio, en hora de Chile
    schedule="0 9 * * *",                                     # todos los días a las 09:00 (cron)
    catchup=False,                                            # no ejecutar los días pasados
    doc_md=__doc__,                                           # muestra el docstring en la interfaz
    default_args={"owner": "arnoldo", "retries": 2},          # 2 reintentos si algo falla
    tags=["tipos_cambio", "bronce"],                          # etiquetas para filtrar
)
def indicadores_bronce():

    @task
    def extraer_tipos_cambio() -> dict:
        """Llama a la API y devuelve la respuesta completa, sin transformarla."""
        parametros = {"base": MONEDA_BASE, "symbols": ",".join(MONEDAS)}
        respuesta = requests.get(API_URL, params=parametros, timeout=30)  # params arma ?base=USD&symbols=...
        respuesta.raise_for_status()      # si la API responde error, la tarea falla y reintenta
        datos = respuesta.json()          # {"amount":1.0, "base":"USD", "date":"...", "rates":{...}}

        print(f"Fecha {datos['date']}: {len(datos['rates'])} monedas recibidas")
        return datos  # diccionario pequeño: está bien pasarlo por XCom

    @task
    def guardar_bronce(datos: dict) -> str:
        """Guarda la respuesta como JSON local, agregando cuándo se extrajo."""
        CARPETA_BRONCE.mkdir(parents=True, exist_ok=True)  # crea la carpeta si no existe

        ahora = dt.now(timezone.utc)
        datos["_extraido_en"] = ahora.isoformat()          # metadata de auditoría, típica en bronce

        # Un archivo por ejecución, con la hora en el nombre para no sobrescribir
        archivo = CARPETA_BRONCE / f"tipos_cambio_{ahora:%Y%m%d_%H%M%S}.json"
        archivo.write_text(json.dumps(datos, ensure_ascii=False, indent=2), encoding="utf-8")

        print(f"Guardado: {archivo}")
        return str(archivo)

    @task(outlets=[Asset("tipos_cambio_bronce")])  # el aviso a plata se publica DESPUÉS de cargar a Snowflake
    def cargar_bronce_snowflake(archivo_nuevo: str) -> int:
        """
        Sincroniza todos los JSON de la carpeta bronce con la tabla de Snowflake.

        Recorre todos los archivos (no solo el nuevo) para cargar también los días
        anteriores. Como borra e inserta por nombre de archivo, ejecutarla varias
        veces deja la tabla igual: no hay duplicados (idempotencia).
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)  # usa la conexión del .env
        hook.run(SQL_CREAR_TABLA)                                  # crea la tabla la primera vez

        archivos = sorted(CARPETA_BRONCE.glob("tipos_cambio_*.json"))
        for archivo in archivos:
            parametros = {
                "archivo": archivo.name,
                "datos": archivo.read_text(encoding="utf-8"),      # el JSON como texto
            }
            hook.run(SQL_BORRAR_ARCHIVO, parameters=parametros)    # si ya estaba, lo quita
            hook.run(SQL_INSERTAR_ARCHIVO, parameters=parametros)  # y lo vuelve a insertar

        total = hook.get_first(f"SELECT COUNT(*) FROM {TABLA_BRONCE}")[0]
        print(f"Archivos sincronizados: {len(archivos)} · filas en {TABLA_BRONCE}: {total}")
        print(f"Archivo de esta ejecución: {archivo_nuevo}")
        return total

    # Dependencias: extraer → guardar → cargar a Snowflake
    cargar_bronce_snowflake(guardar_bronce(extraer_tipos_cambio()))


indicadores_bronce()  # instancia el DAG para que Airflow lo detecte
