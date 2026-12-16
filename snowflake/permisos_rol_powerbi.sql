-- Este rol puede administrar permisos
USE ROLE SECURITYADMIN;

-- Rol exclusivo para lectura desde Power BI
CREATE ROLE IF NOT EXISTS ROL_POWERBI;

-- Puede usar el warehouse; se enciende solo al refrescar y se apaga a los 60 s
GRANT USAGE ON WAREHOUSE WH_AIRFLOW TO ROLE ROL_POWERBI;

-- Puede "ver" la base de datos y el esquema GOLD (nada más)
GRANT USAGE ON DATABASE TIPOS_CAMBIO TO ROLE ROL_POWERBI;
GRANT USAGE ON SCHEMA TIPOS_CAMBIO.GOLD TO ROLE ROL_POWERBI;

-- Puede leer las tablas que existen hoy en GOLD
GRANT SELECT ON ALL TABLES IN SCHEMA TIPOS_CAMBIO.GOLD TO ROLE ROL_POWERBI;

-- CLAVE: el DAG de oro recrea las tablas en cada corrida (CREATE OR REPLACE)
-- y una tabla recreada pierde sus permisos. FUTURE TABLES se los vuelve a dar.
GRANT SELECT ON FUTURE TABLES IN SCHEMA TIPOS_CAMBIO.GOLD TO ROLE ROL_POWERBI;

-- Usuario de servicio con contraseña, igual que USR_AIRFLOW
CREATE USER IF NOT EXISTS USR_POWERBI
  PASSWORD = '<elige_una_clave_segura>'
  TYPE = LEGACY_SERVICE              -- permite contraseña sin MFA (solo para este ejercicio)
  DEFAULT_ROLE = ROL_POWERBI
  DEFAULT_WAREHOUSE = WH_AIRFLOW;

-- Le asignamos el rol
GRANT ROLE ROL_POWERBI TO USER USR_POWERBI;

-- Verificación: deberías ver USAGE y SELECT, nada de CREATE
SHOW GRANTS TO ROLE ROL_POWERBI;
