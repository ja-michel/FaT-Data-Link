-- Create fatdl database and user
CREATE ROLE fatdl WITH LOGIN PASSWORD 'fatdl_pass';
-- CREATE DATABASE fatdl OWNER fatdl;
CREATE SCHEMA IF NOT EXISTS fatdl AUTHORIZATION fatdl;
GRANT ALL PRIVILEGES ON SCHEMA fatdl TO fatdl;

-- Grant all privileges on all current tables in the schema
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA fatdl TO fatdl;

-- Ensure privileges are granted on future tables as well
ALTER DEFAULT PRIVILEGES IN SCHEMA fatdl GRANT ALL PRIVILEGES ON TABLES TO fatdl;

-- Primary Entity Table
CREATE TABLE  IF NOT EXISTS fatdl.tbl_entities (
    entity_id           TEXT PRIMARY KEY,
    version             INTEGER NOT NULL DEFAULT 1,
    payload             JSONB NOT NULL,
    
    -- Idempotency: Stores the ID of the last successfully processed message
    last_correlation_id TEXT,
    
    -- Metadata for debugging and operations
    created_at          TIMESTAMPTZ DEFAULT NOW(),
    updated_at          TIMESTAMPTZ DEFAULT NOW()
);

-- Index for the correlation_id to speed up idempotency lookups
CREATE INDEX idx_entities_correlation_id ON fatdl.tbl_entities(last_correlation_id);


-- Automatically Updating updated_at
CREATE OR REPLACE FUNCTION update_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_entity_modtime
    BEFORE UPDATE ON fatdl.tbl_entities
    FOR EACH ROW
    EXECUTE PROCEDURE update_modified_column();



-- Transactional Outbox Table
CREATE TABLE IF NOT EXISTS fatdl.tbl_outbox (
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT NOT NULL,          -- e.g., 'entity-updates-res'
    message_key   TEXT,                   -- The entity_id (for Kafka partitioning)
    payload       JSONB NOT NULL,         -- The full response message
    created_at    TIMESTAMPTZ DEFAULT NOW()
);



-- Audit Log Table (optional, for debugging and traceability)
CREATE TABLE IF NOT EXISTS fatdl.tbl_entity_audit_log (
    audit_id      BIGSERIAL PRIMARY KEY,
    entity_id     TEXT NOT NULL,
    old_version   INTEGER,
    new_version   INTEGER,
    old_payload   JSONB,
    new_payload   JSONB,
    changed_at    TIMESTAMPTZ DEFAULT NOW(),
    correlation_id TEXT
);



-- Grant all privileges on sequences
GRANT ALL PRIVILEGES ON SEQUENCE fatdl.tbl_outbox_id_seq TO fatdl;
GRANT ALL PRIVILEGES ON SEQUENCE fatdl.tbl_entity_audit_log_audit_id_seq TO fatdl;