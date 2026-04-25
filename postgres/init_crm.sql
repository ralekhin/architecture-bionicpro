ALTER SYSTEM SET wal_level = logical;
SELECT pg_reload_conf();

-- Создание таблицы клиентов и протезов
CREATE TABLE IF NOT EXISTS crm_clients (
    user_id          VARCHAR(255) PRIMARY KEY,
    user_name        VARCHAR(255) NOT NULL,
    email            VARCHAR(255),
    prosthesis_id    VARCHAR(100) NOT NULL,
    prosthesis_model VARCHAR(100),
    created_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Вставка тестовых данных (сопоставлены с пользователями из Keycloak и LDAP)
INSERT INTO crm_clients (user_id, user_name, email, prosthesis_id, prosthesis_model)
VALUES
    ('user1', 'User One', 'user1@example.com', 'PROS-001', 'BionicPro X1'),
    ('user2', 'User Two', 'user2@example.com', 'PROS-002', 'BionicPro X2'),
    ('prothetic1', 'Prothetic One', 'prothetic1@example.com', 'PROS-003', 'BionicPro Elite'),
    ('french.user1', 'Jean Dupont', 'jean.dupont@bionicpro.fr', 'PROS-001', 'BionicPro X1')
ON CONFLICT (user_id) DO NOTHING;