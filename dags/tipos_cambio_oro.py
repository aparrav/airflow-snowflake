"""
## Tipos de cambio → capa oro

Construye tablas listas para el negocio a partir de la capa plata
(include/plata/tipos_cambio.csv), usando solo Python y archivos CSV.

**Cuándo corre:** sin horario fijo. Se ejecuta automáticamente cada vez que
la capa plata publica datos nuevos (Asset "tipos_cambio_plata").

**Tablas que genera (en include/oro/):**
- variacion_diaria.csv: por moneda y fecha, la tasa, la del día anterior
  y la variación porcentual.
- resumen_monedas.csv: por moneda, cantidad de días con datos, rango de
  fechas, mínimo, máximo, promedio y última tasa.

Las dos tareas no dependen una de la otra, por eso Airflow las ejecuta
en paralelo. Cada ejecución reconstruye las tablas completas (idempotencia).
"""

import csv                                    # para leer plata y escribir las tablas oro
from pathlib import Path                      # para manejar rutas de archivos

from airflow.sdk import Asset, dag, task      # Asset: dato que dispara este DAG
from pendulum import datetime                 # fechas con zona horaria

# Rutas DENTRO del contenedor (Astro las sincroniza con include/ de tu Windows)
ARCHIVO_PLATA = Path("/usr/local/airflow/include/plata/tipos_cambio.csv")
CARPETA_ORO = Path("/usr/local/airflow/include/oro")

# El mismo nombre que publica el DAG de plata en su "outlet"
PLATA_TIPOS_CAMBIO = Asset("tipos_cambio_plata")


def leer_plata() -> list[dict]:
    """
    Lee la tabla de plata y devuelve sus filas, convirtiendo la tasa a número.

    csv.DictReader entrega todo como texto: "0.91912" en vez de 0.91912.
    Por eso convertimos la tasa con float(); sin eso, ordenar o promediar
    daría resultados incorrectos.
    """
    if not ARCHIVO_PLATA.exists():
        # Mensaje claro en el log si plata aún no se ha ejecutado
        raise FileNotFoundError(f"No existe la tabla de plata: {ARCHIVO_PLATA}. Ejecuta primero la capa plata.")

    with ARCHIVO_PLATA.open(newline="", encoding="utf-8") as f:
        filas = list(csv.DictReader(f))

    for fila in filas:
        fila["tasa"] = float(fila["tasa"])
    print(f"Filas leídas de plata: {len(filas)}")
    return filas


def agrupar_por_moneda(filas: list[dict]) -> dict[str, list[dict]]:
    """
    Separa las filas por moneda y ordena cada grupo por fecha.

    Resultado: {"EUR": [fila del 09-12, fila del 10-12], "GBP": [...], ...}
    Es el equivalente en Python a PARTITION BY moneda ORDER BY fecha en SQL.
    """
    grupos = {}
    for fila in filas:
        grupos.setdefault(fila["moneda"], []).append(fila)  # crea la lista la primera vez que aparece la moneda

    for moneda in grupos:
        grupos[moneda].sort(key=lambda f: f["fecha"])       # las fechas ISO se ordenan bien como texto
    return grupos


def escribir_csv(nombre_archivo: str, columnas: list[str], filas: list[dict]) -> str:
    """Escribe una tabla oro como CSV. "w" sobrescribe: la tabla se reconstruye completa."""
    CARPETA_ORO.mkdir(parents=True, exist_ok=True)
    destino = CARPETA_ORO / nombre_archivo

    with destino.open("w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=columnas)
        escritor.writeheader()
        escritor.writerows(filas)

    print(f"{nombre_archivo}: {len(filas)} filas en {destino}")
    return str(destino)


@dag(
    start_date=datetime(2026, 12, 1, tz="America/Santiago"),
    schedule=[PLATA_TIPOS_CAMBIO],   # sin horario: corre cuando plata publica datos nuevos
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "arnoldo", "retries": 2},
    tags=["tipos_cambio", "oro"],
)
def tipos_cambio_oro():

    @task
    def construir_variacion_diaria() -> str:
        """
        Tabla oro 1: variación porcentual de cada moneda respecto del día anterior.

        Fórmula: variacion_pct = (tasa_hoy / tasa_anterior - 1) * 100
        El primer día de cada moneda no tiene día anterior, así que su
        variación queda vacía. Es lo correcto: no hay contra qué comparar.
        (En SQL esto se resuelve con LAG(tasa) OVER (PARTITION BY moneda ORDER BY fecha).)
        """
        resultado = []
        for moneda, filas in agrupar_por_moneda(leer_plata()).items():
            tasa_anterior = None                      # el primer día no tiene anterior
            for fila in filas:
                variacion = None
                if tasa_anterior is not None:
                    variacion = round((fila["tasa"] / tasa_anterior - 1) * 100, 4)

                resultado.append({
                    "fecha": fila["fecha"],
                    "moneda": moneda,
                    "tasa": fila["tasa"],
                    "tasa_anterior": tasa_anterior,   # None se escribe como celda vacía en el CSV
                    "variacion_pct": variacion,
                })
                tasa_anterior = fila["tasa"]          # la tasa de hoy será la "anterior" de mañana

        columnas = ["fecha", "moneda", "tasa", "tasa_anterior", "variacion_pct"]
        return escribir_csv("variacion_diaria.csv", columnas, resultado)

    @task
    def construir_resumen_monedas() -> str:
        """
        Tabla oro 2: una fila por moneda con las estadísticas del período.
        (En SQL sería un GROUP BY moneda con MIN, MAX, AVG y COUNT.)
        """
        resultado = []
        for moneda, filas in sorted(agrupar_por_moneda(leer_plata()).items()):
            tasas = [f["tasa"] for f in filas]
            resultado.append({
                "moneda": moneda,
                "dias_con_dato": len(filas),
                "desde": filas[0]["fecha"],            # el grupo está ordenado: primera fila = fecha más antigua
                "hasta": filas[-1]["fecha"],           # última fila = fecha más reciente
                "tasa_minima": min(tasas),
                "tasa_maxima": max(tasas),
                "tasa_promedio": round(sum(tasas) / len(tasas), 6),
                "tasa_ultima": filas[-1]["tasa"],      # la tasa de la fecha más reciente
            })

        columnas = ["moneda", "dias_con_dato", "desde", "hasta",
                    "tasa_minima", "tasa_maxima", "tasa_promedio", "tasa_ultima"]
        return escribir_csv("resumen_monedas.csv", columnas, resultado)

    # Sin dependencias entre ellas: Airflow las ejecuta en paralelo
    construir_variacion_diaria()
    construir_resumen_monedas()


tipos_cambio_oro()