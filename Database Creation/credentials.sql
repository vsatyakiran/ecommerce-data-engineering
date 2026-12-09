CREATE USER 'ecommerce_db_user'@'%'
IDENTIFIED BY 'Metrix@48';

GRANT SELECT ON ecommerce_db.*
TO 'ecommerce_db_user'@'%';

SELECT CURRENT_USER();

SHOW GRANTS FOR CURRENT_USER();

SHOW GRANTS FOR 'ecommerce_db_user'@'%';


GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT
ON *.*
TO 'ecommerce_db_user';