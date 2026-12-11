-- ============================================================================
-- Capa oro: TIPOS_CAMBIO.GOLD.VARIACION_DIARIA
--
-- Por moneda y fecha: la tasa, la del día anterior y la variación porcentual.
-- LAG() trae el valor de la fila anterior DENTRO de cada moneda (PARTITION BY),
-- ordenando por fecha. El primer día no tiene anterior: su variación queda NULL.
-- ============================================================================
CREATE OR REPLACE TABLE TIPOS_CAMBIO.GOLD.VARIACION_DIARIA AS
SELECT
    fecha,
    moneda_base,
    moneda,
    tasa,
    LAG(tasa) OVER (PARTITION BY moneda_base, moneda ORDER BY fecha)            AS tasa_anterior,
    ROUND(100 * (tasa / LAG(tasa) OVER (PARTITION BY moneda_base, moneda ORDER BY fecha) - 1), 4)
                                                                                AS variacion_pct
FROM TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO
ORDER BY moneda, fecha;
