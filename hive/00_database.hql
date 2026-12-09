-- Base Hive du projet. Variables passées par beeline :
--   --hivevar DB=dora_hadoop --hivevar BASE=/user/hadoop/datalake
CREATE DATABASE IF NOT EXISTS ${hivevar:DB}
COMMENT 'Projet 08 DORA - industrialisation (raw, reference, processed, audit)';
