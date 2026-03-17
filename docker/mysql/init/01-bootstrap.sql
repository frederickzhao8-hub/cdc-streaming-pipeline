-- Replication user used by the CDC producer for both metadata lookups and binlog access.
CREATE USER IF NOT EXISTS 'cdc_user'@'%' IDENTIFIED WITH mysql_native_password BY 'cdc_password';
CREATE USER IF NOT EXISTS 'cdc_user'@'localhost' IDENTIFIED WITH mysql_native_password BY 'cdc_password';
CREATE USER IF NOT EXISTS 'cdc_user'@'127.0.0.1' IDENTIFIED WITH mysql_native_password BY 'cdc_password';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'cdc_user'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'cdc_user'@'localhost';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'cdc_user'@'127.0.0.1';
FLUSH PRIVILEGES;

USE inventory;

-- Demo table used by the README walkthrough and end-to-end verification.
CREATE TABLE IF NOT EXISTS customers (
    id BIGINT PRIMARY KEY,
    email VARCHAR(255) NOT NULL,
    full_name VARCHAR(255) NOT NULL,
    status VARCHAR(32) NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO customers (id, email, full_name, status)
VALUES
    (1, 'alice@example.com', 'Alice Chen', 'ACTIVE'),
    (2, 'bob@example.com', 'Bob Diaz', 'ACTIVE')
ON DUPLICATE KEY UPDATE
    email = VALUES(email),
    full_name = VALUES(full_name),
    status = VALUES(status),
    updated_at = CURRENT_TIMESTAMP;
