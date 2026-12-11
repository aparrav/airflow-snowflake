-- ============================================================================
-- Capa oro: TIPOS_CAMBIO.GOLD.RESUMEN_MONEDAS
--
-- Una fila por moneda con las estadísticas del período.
-- MAX_BY(tasa, fecha) devuelve la tasa de la fecha más reciente
-- (equivale a "la última tasa conocida").
-- ============================================================================
CREATE OR REPLACE TABLE TIPOS_CAMBIO.GOLD.RESUMEN_MONEDAS AS
SELECT
    moneda_base,
    moneda,
    COUNT(*)               AS dias_con_dato,
    MIN(fecha)             AS desde,
    MAX(fecha)             AS hasta,
    MIN(tasa)              AS tasa_minima,
    MAX(tasa)              AS tasa_maxima,
    ROUND(AVG(tasa), 6)    AS tasa_promedio,
    MAX_BY(tasa, fecha)    AS tasa_ultima
FROM TIPOS_CAMBIO.SILVER.TIPOS_CAMBIO
GROUP BY moneda_base, moneda
ORDER BY moneda;
