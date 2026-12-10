"""
## Tipos de cambio → capa plata

Lee todos los archivos JSON de la capa bronce y construye una tabla limpia
en include/plata/tipos_cambio.csv, con una fila por fecha y moneda.

**Cuándo corre:** no tiene horario fijo. Se ejecuta automáticamente cada vez
que el DAG de bronce publica datos nuevos (Asset "tipos_cambio_bronce").

**Qué garantiza la capa plata:**
- Formato tabular: una fila por (fecha, moneda_base, moneda).
- Tipos correctos: la tasa es un número; la fecha, texto ISO (AAAA-MM-DD).
- Validación: se descartan tasas vacías, no numéricas o menores o iguales a cero.
- Sin duplicados: si bronce se ejecutó varias veces el mismo día, se conserva
  la extracción más reciente.
- Reproducible: cada ejecución reconstruye la tabla completa desde bronce,
  así que correrla dos veces da el mismo resultado (idempotencia).
"""

import csv                                    # para escribir la tabla en formato CSV
import json                                   # para leer los archivos de bronce
from pathlib import Path                      # para manejar rutas de archivos

from airflow.sdk import Asset, dag, task      # Asset: dato que dispara este DAG
from pendulum import datetime                 # fechas con zona horaria

# Rutas DENTRO del contenedor (Astro las sincroniza con include/ de tu Windows)
CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")
CARPETA_PLATA = Path("/usr/local/airflow/include/plata")
ARCHIVO_PLATA = CARPETA_PLATA / "tipos_cambio.csv"

# El mismo nombre que usa el DAG de bronce en su "outlet": así se conectan ambos DAGs
BRONCE_TIPOS_CAMBIO = Asset("tipos_cambio_bronce")

# Orden de las columnas de la tabla de plata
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

    @task
    def normalizar_bronce() -> list[dict]:
        """
        Lee cada JSON de bronce y "aplana" el diccionario de tasas:
        una respuesta con 5 monedas se convierte en 5 filas.

        Ejemplo de entrada (un archivo de bronce):
            {"base": "USD", "date": "2026-12-09",
             "rates": {"EUR": 0.919, "GBP": 0.766}, "_extraido_en": "..."}

        Salida (2 filas):
            {"fecha": "2026-12-09", "moneda_base": "USD", "moneda": "EUR", "tasa": 0.919, ...}
            {"fecha": "2026-12-09", "moneda_base": "USD", "moneda": "GBP", "tasa": 0.766, ...}
        """
        filas = []
        descartadas = 0

        # glob busca archivos por patrón: solo los de tipos de cambio, no los antiguos de mindicador
        archivos = sorted(CARPETA_BRONCE.glob("tipos_cambio_*.json"))
        print(f"Archivos de bronce encontrados: {len(archivos)}")

        for archivo in archivos:
            datos = json.loads(archivo.read_text(encoding="utf-8"))

            # Recorre cada par moneda → tasa del diccionario "rates"
            for moneda, tasa in datos["rates"].items():

                # Validación: la tasa debe ser un número positivo.
                # isinstance descarta textos o nulos; bool se excluye porque en Python True cuenta como número.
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
                    "archivo_origen": archivo.name,           # trazabilidad: de qué archivo salió
                })

        print(f"Filas válidas: {len(filas)} · descartadas: {descartadas}")
        # Nota: pasamos las filas por XCom porque son pocas (unas 5 por día).
        # Con volúmenes grandes, esta tarea escribiría un archivo y retornaría solo su ruta.
        return filas

    @task(outlets=[Asset("tipos_cambio_plata")])  # al terminar, avisa que plata tiene datos nuevos
    def deduplicar_y_guardar(filas: list[dict]) -> str:
        """
        Deja una sola fila por (fecha, moneda_base, moneda) y escribe la tabla.

        Si bronce corrió dos veces el mismo día, habrá dos filas para la misma
        fecha y moneda. Se conserva la de extraido_en más reciente, porque es
        la versión más actualizada del dato.
        """
        mejores = {}
        for fila in filas:
            clave = (fila["fecha"], fila["moneda_base"], fila["moneda"])
            # Las fechas ISO se pueden comparar como texto: "2026-12-10" > "2026-12-09"
            if clave not in mejores or fila["extraido_en"] > mejores[clave]["extraido_en"]:
                mejores[clave] = fila

        # Orden estable: por fecha y luego por moneda, para que el archivo sea fácil de leer y comparar
        resultado = sorted(mejores.values(), key=lambda f: (f["fecha"], f["moneda"]))

        CARPETA_PLATA.mkdir(parents=True, exist_ok=True)
        # "w" sobrescribe: la tabla se reconstruye completa en cada ejecución (idempotencia)
        with ARCHIVO_PLATA.open("w", newline="", encoding="utf-8") as f:
            escritor = csv.DictWriter(f, fieldnames=COLUMNAS)
            escritor.writeheader()
            escritor.writerows(resultado)

        print(f"Duplicados eliminados: {len(filas) - len(resultado)}")
        print(f"Tabla de plata: {len(resultado)} filas en {ARCHIVO_PLATA}")
        return str(ARCHIVO_PLATA)

    # Dependencia: deduplicar_y_guardar recibe las filas de normalizar_bronce
    deduplicar_y_guardar(normalizar_bronce())


tipos_cambio_plata()