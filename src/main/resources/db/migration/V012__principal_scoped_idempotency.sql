-- Scope REST API idempotency keys to the authenticated principal so distinct
-- operators/workspaces cannot collide on or replay each other's responses.
ALTER TABLE api_idempotency_keys
    DROP CONSTRAINT api_idempotency_keys_pkey;

ALTER TABLE api_idempotency_keys
    ADD CONSTRAINT pk_api_idempotency_principal_scope_key
    PRIMARY KEY (principal, scope, idempotency_key);
