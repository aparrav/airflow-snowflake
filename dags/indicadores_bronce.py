"""
## Tipos de cambio → capa bronce

Extrae tipos de cambio diarios del dólar (USD) desde la API pública Frankfurter
(datos del Banco Central Europeo, sin credenciales) y guarda la respuesta
sin transformar como JSON en include/bronce/. Más adelante el destino será
una tabla bronce en Snowflake.
"""

import json                                   # para escribir el archivo JSON
from datetime import datetime as dt, timezone # para marcar la hora de extracción
from pathlib import Path                      # para manejar rutas de archivos

import requests                               # para llamar a la API
from airflow.sdk import Asset,dag, task             # decoradores de Airflow 3 (TaskFlow API)
from pendulum import datetime                 # fechas con zona horaria

# Constantes del pipeline: para cambiar monedas, solo editas esta lista
API_URL = "https://api.frankfurter.dev/v1/latest"
MONEDA_BASE = "USD"
MONEDAS = ["EUR", "GBP", "JPY", "BRL", "MXN"]

# Ruta DENTRO del contenedor; Astro la sincroniza con la carpeta include/ de tu Windows
CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),  # fecha de inicio, en hora de Chile
    schedule="0 9 * * *",                                     # todos los días a las 09:00 (cron)
    catchup=False,                                            # no ejecutar los días pasados
    doc_md=__doc__,                                           # muestra el docstring en la interfaz
    default_args={"owner": "arnoldo", "retries": 2},          # 2 reintentos si la API falla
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

    @task(outlets=[Asset("tipos_cambio_bronce")])  # al terminar, avisa que bronce tiene datos nuevos
    def guardar_bronce(datos: dict) -> str:
        """Guarda la respuesta como JSON, agregando cuándo se extrajo."""
        CARPETA_BRONCE.mkdir(parents=True, exist_ok=True)  # crea la carpeta si no existe

        ahora = dt.now(timezone.utc)
        datos["_extraido_en"] = ahora.isoformat()          # metadata de auditoría, típica en bronce

        # Un archivo por ejecución, con la hora en el nombre para no sobrescribir
        archivo = CARPETA_BRONCE / f"tipos_cambio_{ahora:%Y%m%d_%H%M%S}.json"
        archivo.write_text(json.dumps(datos, ensure_ascii=False, indent=2), encoding="utf-8")

        print(f"Guardado: {archivo}")
        return str(archivo)  # la ruta (no los datos) es lo que conviene pasar por XCom

    # Dependencia: guardar_bronce recibe lo que devuelve extraer_tipos_cambio
    guardar_bronce(extraer_tipos_cambio())


indicadores_bronce()  # instancia el DAG para que Airflow lo detecte