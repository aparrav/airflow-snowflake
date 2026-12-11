"""
## Tipos de cambio → capa plata

Construye la capa plata en dos versiones que conviven mientras migramos a Snowflake:

1. **Local (Python):** lee los JSON de include/bronce/ y escribe
   include/plata/tipos_cambio.csv. Es la que todavía usa la capa oro.
2. **Snowflake (SQL):** ejecuta include/sql/silver_tipos_cambio.sql, que construye
   TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO a partir de la tabla de bronce.

**Cuándo corre:** sin horario fijo. Se ejecuta automáticamente cada vez que
el DAG de bronce publica datos nuevos (Asset "tipos_cambio_bronce").

**Qué garantiza la capa plata (en ambas versiones):**
- Una fila por (fecha, moneda_base, moneda).
- Solo tasas numéricas y mayores que cero.
- Sin duplicados: se conserva la extracción más reciente de cada dato.
- Reproducible: cada ejecución reconstruye la tabla completa (idempotencia).
"""

import csv                                    # para escribir la tabla local en formato CSV
import json                                   # para leer los archivos de bronce
from pathlib import Path                      # para manejar rutas de archivos

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook  # cliente de Snowflake para Airflow
from airflow.sdk import Asset, dag, task      # Asset: dato que dispara este DAG
from pendulum import datetime                 # fechas con zona horaria

# Rutas DENTRO del contenedor (Astro las sincroniza con include/ de tu Windows)
CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")
CARPETA_PLATA = Path("/usr/local/airflow/include/plata")
ARCHIVO_PLATA = CARPETA_PLATA / "tipos_cambio.csv"

# SQL de la capa plata en Snowflake, en su propio archivo (fácil de probar y revisar)
ARCHIVO_SQL_PLATA = Path("/usr/local/airflow/include/sql/silver_tipos_cambio.sql")
SNOWFLAKE_CONN_ID = "snowflake_default"          # conexión definida en el .env
TABLA_PLATA = "TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO"

# El mismo nombre que usa el DAG de bronce en su "outlet": así se conectan ambos DAGs
BRONCE_TIPOS_CAMBIO = Asset("tipos_cambio_bronce")

# Orden de las columnas de la tabla de plata local
COLUMNAS = ["fecha", "moneda_base", "moneda", "tasa", "extraido_en", "archivo_origen"]


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),
    schedule=[BRONCE_TIPOS_CAMBIO],   # sin horario: corre cuando bronce publica datos nuevos
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "arnoldo", "retries": 2},
    tags=["tipos_cambio", "plata"],
)
def tipos_cambio_plata():

    # ------------------------------------------------------------------
    # Versión local (Python + CSV): se mantiene hasta migrar oro (parte 4c)
    # ------------------------------------------------------------------

    @task
    def normalizar_bronce() -> list[dict]:
        """
        Lee cada JSON de bronce y "aplana" el diccionario de tasas:
        una respuesta con 5 monedas se convierte en 5 filas.
        """
        filas = []
        descartadas = 0

        # glob busca archivos por patrón: solo los de tipos de cambio
        archivos = sorted(CARPETA_BRONCE.glob("tipos_cambio_*.json"))
        print(f"Archivos de bronce encontrados: {len(archivos)}")

        for archivo in archivos:
            datos = json.loads(archivo.read_text(encoding="utf-8"))

            for moneda, tasa in datos["rates"].items():
                # Validación: la tasa debe ser un número positivo (bool se excluye: en Python True cuenta como número)
                if not isinstance(tasa, (int, float)) or isinstance(tasa, bool) or tasa <= 0:
                    descartadas += 1
                    print(f"Descartada: {archivo.name} {moneda}={tasa!r}")
                    continue

                filas.append({
                    "fecha": datos["date"],                   # fecha que informa la fuente
                    "moneda_base": datos["base"],             # moneda de referencia (USD)
                    "moneda": moneda,
                    "tasa": float(tasa),                      # tipo explícito: siempre decimal
                    "extraido_en": datos["_extraido_en"],     # cuándo lo bajamos (para deduplicar)
                    "archivo_origen": archivo.name,           # trazabilidad
                })

        print(f"Filas válidas: {len(filas)} · descartadas: {descartadas}")
        return filas  # pocas filas: está bien pasarlas por XCom

    @task(outlets=[Asset("tipos_cambio_plata")])  # avisa a oro (que todavía lee el CSV local)
    def deduplicar_y_guardar(filas: list[dict]) -> str:
        """Deja una sola fila por (fecha, moneda_base, moneda) y escribe el CSV local."""
        mejores = {}
        for fila in filas:
            clave = (fila["fecha"], fila["moneda_base"], fila["moneda"])
            # Las fechas ISO se pueden comparar como texto: se queda la extracción más reciente
            if clave not in mejores or fila["extraido_en"] > mejores[clave]["extraido_en"]:
                mejores[clave] = fila

        resultado = sorted(mejores.values(), key=lambda f: (f["fecha"], f["moneda"]))

        CARPETA_PLATA.mkdir(parents=True, exist_ok=True)
        with ARCHIVO_PLATA.open("w", newline="", encoding="utf-8") as f:   # "w" sobrescribe: idempotencia
            escritor = csv.DictWriter(f, fieldnames=COLUMNAS)
            escritor.writeheader()
            escritor.writerows(resultado)

        print(f"Duplicados eliminados: {len(filas) - len(resultado)}")
        print(f"Tabla de plata local: {len(resultado)} filas en {ARCHIVO_PLATA}")
        return str(ARCHIVO_PLATA)

    # ------------------------------------------------------------------
    # Versión Snowflake (SQL)
    # ------------------------------------------------------------------

    @task
    def construir_plata_snowflake() -> int:
        """
        Ejecuta el SQL de plata en Snowflake y devuelve cuántas filas quedaron.

        Toda la lógica (aplanar, validar, deduplicar) vive en el archivo .sql:
        Python solo lo lee y se lo entrega a Snowflake. Así, el que transforma
        los datos es Snowflake, y Airflow solo orquesta.
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)   # usa la conexión del .env
        sql = ARCHIVO_SQL_PLATA.read_text(encoding="utf-8")          # lee el archivo SQL
        hook.run(sql)                                                # lo ejecuta en Snowflake

        total = hook.get_first(f"SELECT COUNT(*) FROM {TABLA_PLATA}")[0]
        print(f"Tabla de plata en Snowflake: {total} filas en {TABLA_PLATA}")
        return total

    # Dependencias:
    # - local: normalizar → deduplicar y guardar
    # - Snowflake: independiente de la local, corre en paralelo
    deduplicar_y_guardar(normalizar_bronce())
    construir_plata_snowflake()


tipos_cambio_plata()
