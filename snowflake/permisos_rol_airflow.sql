-- ============================================================================
-- Permisos de mínimo privilegio para ROL_AIRFLOW
--
-- Reemplaza el GRANT ALL inicial (unos 92 privilegios por esquema) por solo
-- lo que el pipeline necesita:
--   * USAGE en warehouse, base de datos y esquemas: poder "entrar"
--   * CREATE TABLE en cada esquema: crear o reemplazar sus tablas
--
-- No se otorgan SELECT, INSERT ni DELETE: el rol es DUEÑO de las tablas que
-- crea, y el dueño tiene todos los permisos sobre ellas.
--
-- Se ejecuta con SYSADMIN, dueño de la base, los esquemas y el warehouse.
-- Es idempotente: se puede ejecutar varias veces con el mismo resultado.
-- ============================================================================
USE ROLE SYSADMIN;

-- 1. Quitar todos los privilegios de esquema otorgados con GRANT ALL.
--    Esto NO afecta a las tablas: siguen siendo de ROL_AIRFLOW.
REVOKE ALL ON SCHEMA TIPOS_CAMBIO.BRONZE FROM ROLE ROL_AIRFLOW;
REVOKE ALL ON SCHEMA TIPOS_CAMBIO.SILVER FROM ROLE ROL_AIRFLOW;
REVOKE ALL ON SCHEMA TIPOS_CAMBIO.GOLD   FROM ROLE ROL_AIRFLOW;

-- 2. Otorgar solo lo necesario
GRANT USAGE ON WAREHOUSE WH_AIRFLOW   TO ROLE ROL_AIRFLOW;   -- ejecutar consultas
GRANT USAGE ON DATABASE  TIPOS_CAMBIO TO ROLE ROL_AIRFLOW;   -- ver la base de datos

GRANT USAGE, CREATE TABLE ON SCHEMA TIPOS_CAMBIO.BRONZE TO ROLE ROL_AIRFLOW;   -- bronce: crear TIPOS_CAMBIO_RAW
GRANT USAGE, CREATE TABLE ON SCHEMA TIPOS_CAMBIO.SILVER TO ROLE ROL_AIRFLOW;   -- plata: CREATE OR REPLACE TABLE
GRANT USAGE, CREATE TABLE ON SCHEMA TIPOS_CAMBIO.GOLD   TO ROLE ROL_AIRFLOW;   -- oro: CREATE OR REPLACE TABLE

-- 3. Verificar: deberían quedar 8 permisos
SHOW GRANTS TO ROLE ROL_AIRFLOW;
