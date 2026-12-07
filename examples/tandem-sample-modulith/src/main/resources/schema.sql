-- [DEMO-ONLY] The order module's own table. Tandem's tables come from TandemTestContainer, and Spring
-- Modulith's event_publication table from its own schema initialization (application.yml).
CREATE TABLE IF NOT EXISTS sample_order (
    id       VARCHAR(64) PRIMARY KEY,
    customer VARCHAR(64) NOT NULL,
    lines    INT         NOT NULL,
    status   VARCHAR(16) NOT NULL
);
