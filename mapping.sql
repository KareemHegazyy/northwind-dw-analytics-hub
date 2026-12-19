CREATE EXTENSION IF NOT EXISTS postgres_fdw;

DROP SCHEMA IF EXISTS nw_source CASCADE;
CREATE SCHEMA nw_source;

DROP SERVER IF EXISTS nw_server CASCADE;
CREATE SERVER nw_server
FOREIGN DATA WRAPPER postgres_fdw
OPTIONS (host 'localhost', port '5432', dbname 'NorthWind'); -- عدّل الاسم هنا لو طلع مختلف في النتيجة

CREATE USER MAPPING FOR postgres
SERVER nw_server
OPTIONS (user 'postgres', password '1234'); -- عدّل الباسورد لبأسورد postgres عندك

IMPORT FOREIGN SCHEMA public
FROM SERVER nw_server
INTO nw_source;