-- ============================================================================
-- Capa plata: TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO
--
-- Lee los JSON crudos de bronce y construye una tabla limpia:
--   * una fila por (fecha, moneda_base, moneda)
--   * solo tasas numéricas y mayores que cero
--   * si hay varias extracciones del mismo dato, se conserva la más reciente
--
-- CREATE OR REPLACE reconstruye la tabla completa en cada ejecución:
-- correrla dos veces da el mismo resultado (idempotencia).
-- ============================================================================
CREATE OR REPLACE TABLE TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO AS

WITH aplanado AS (
    -- 1. Aplanar: LATERAL FLATTEN convierte el diccionario "rates" en filas,
    --    una por moneda. t.key es la moneda (EUR, GBP...) y t.value su tasa.
    SELECT
        b.datos:date::DATE                                   AS fecha,        -- fecha del negocio (la que informa la API)
        b.datos:base::VARCHAR                                AS moneda_base,  -- USD
        t.key::VARCHAR                                       AS moneda,
        TRY_TO_DOUBLE(t.value::VARCHAR)                      AS tasa,         -- TRY_: si no es número, devuelve NULL en vez de fallar
        TRY_TO_TIMESTAMP_TZ(b.datos:_extraido_en::VARCHAR)   AS extraido_en,  -- fecha de extracción (para deduplicar)
        b.archivo_origen                                                      -- trazabilidad: de qué archivo vino
    FROM TIPOS_CAMBIO.BRONZE.TIPOS_CAMBIO_RAW b,
         LATERAL FLATTEN(input => b.datos:rates) t
),

validado AS (
    -- 2. Validar: descartar tasas vacías, no numéricas o menores o iguales a cero
    SELECT *
    FROM aplanado
    WHERE tasa IS NOT NULL
      AND tasa > 0
)

-- 3. Deduplicar: numerar las filas de cada (fecha, moneda_base, moneda)
--    de la extracción más reciente a la más antigua, y quedarse con la número 1.
--    QUALIFY es a las funciones de ventana lo que HAVING es a GROUP BY:
--    filtra por el resultado de ROW_NUMBER() sin necesidad de una subconsulta.
SELECT
    fecha,
    moneda_base,
    moneda,
    tasa,
    extraido_en,
    archivo_origen
FROM validado
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY fecha, moneda_base, moneda
    ORDER BY extraido_en DESC
) = 1
ORDER BY fecha, moneda;
