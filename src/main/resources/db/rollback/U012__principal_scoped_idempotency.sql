-- DESTRUCTIVE / FAILS LOUDLY on conflicting keys: restores the pre-v0.3.0
-- global idempotency key primary key. If multiple principals used the same key,
-- PostgreSQL rejects this rollback rather than silently discarding a tenant's
-- replay record. Take a verified backup and reconcile keys before rolling back.
ALTER TABLE api_idempotency_keys
    DROP CONSTRAINT pk_api_idempotency_principal_scope_key;

ALTER TABLE api_idempotency_keys
    ADD CONSTRAINT api_idempotency_keys_pkey PRIMARY KEY (idempotency_key);
