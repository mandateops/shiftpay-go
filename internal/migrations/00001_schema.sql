-- ShiftPay schema. Money is BIGINT minor units (cents). Financial history is append-only.

-- +goose Up
CREATE TABLE tenants (
  id         TEXT PRIMARY KEY,
  status     TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Idempotent command store. Same key and body hash replays; a different body is a conflict.
CREATE TABLE commands (
  tenant_id       TEXT NOT NULL REFERENCES tenants (id),
  route_family    TEXT NOT NULL,
  idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 8 AND 128),
  request_hash    TEXT NOT NULL,
  status_code     INT NOT NULL,
  response        JSONB NOT NULL,
  actor_id        TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, route_family, idempotency_key)
);

CREATE TABLE workers (
  id                 TEXT PRIMARY KEY,
  tenant_id          TEXT NOT NULL REFERENCES tenants (id),
  external_worker_id TEXT NOT NULL,
  UNIQUE (tenant_id, external_worker_id)
);

-- A bank change inserts a new version and supersedes the old one. Approved manifests pin a version.
-- provider_recipient_code is the Paystack recipient code produced by the tenant's tokenisation step.
CREATE TABLE recipients (
  id                      TEXT PRIMARY KEY,
  tenant_id               TEXT NOT NULL REFERENCES tenants (id),
  worker_id               TEXT NOT NULL REFERENCES workers (id),
  version                 INT NOT NULL,
  display_name            TEXT NOT NULL,
  bank_code               TEXT NOT NULL,
  provider_recipient_code TEXT NOT NULL,
  bank_fingerprint        TEXT NOT NULL,
  masked_account          TEXT NOT NULL,
  status                  TEXT NOT NULL CHECK (status IN ('pending_validation', 'verified', 'superseded')),
  verified_by             TEXT,
  verified_at             TIMESTAMPTZ,
  created_by              TEXT NOT NULL,
  created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, worker_id, version)
);
CREATE UNIQUE INDEX recipients_one_active ON recipients (worker_id) WHERE status <> 'superseded';

CREATE TABLE pay_runs (
  id                TEXT PRIMARY KEY,
  tenant_id         TEXT NOT NULL REFERENCES tenants (id),
  external_batch_id TEXT NOT NULL,
  request_hash      TEXT NOT NULL,
  currency          TEXT NOT NULL CHECK (currency = 'ZAR'),
  manifest_hash     TEXT,
  total_minor       BIGINT NOT NULL CHECK (total_minor > 0),
  item_count        INT NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
  state             TEXT NOT NULL CHECK (state IN ('draft', 'validated', 'pending_approval', 'approved', 'dispatched')),
  created_by        TEXT NOT NULL,
  submitted_by      TEXT,
  approved_by       TEXT,
  approved_at       TIMESTAMPTZ,
  dispatched_by     TEXT,
  version           INT NOT NULL DEFAULT 1,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, external_batch_id)
);

CREATE TABLE pay_run_approvals (
  run_id        TEXT NOT NULL REFERENCES pay_runs (id),
  approver_id   TEXT NOT NULL,
  manifest_hash TEXT NOT NULL,
  reason        TEXT NOT NULL,
  approved_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, approver_id)
);

-- Item terms are frozen at validation (recipient_version) and never edited afterwards.
CREATE TABLE pay_run_items (
  id                TEXT PRIMARY KEY,
  run_id            TEXT NOT NULL REFERENCES pay_runs (id),
  tenant_id         TEXT NOT NULL REFERENCES tenants (id),
  worker_id         TEXT NOT NULL REFERENCES workers (id),
  recipient_id      TEXT NOT NULL REFERENCES recipients (id),
  recipient_version INT,
  amount_minor      BIGINT NOT NULL CHECK (amount_minor > 0),
  earning_ref       TEXT NOT NULL,
  UNIQUE (run_id, earning_ref)
);
CREATE INDEX pay_run_items_run ON pay_run_items (run_id, id);

-- One logical payout per item. provider_reference is sent on every attempt and never changes.
CREATE TABLE payouts (
  id                     TEXT PRIMARY KEY,
  tenant_id              TEXT NOT NULL REFERENCES tenants (id),
  run_id                 TEXT NOT NULL REFERENCES pay_runs (id),
  item_id                TEXT NOT NULL UNIQUE REFERENCES pay_run_items (id),
  recipient_code         TEXT NOT NULL,
  provider_reference     TEXT NOT NULL UNIQUE,
  amount_minor           BIGINT NOT NULL CHECK (amount_minor > 0),
  state                  TEXT NOT NULL CHECK (state IN ('queued', 'submitting', 'provider_pending', 'outcome_unknown',
                                                        'succeeded', 'failed', 'reversed', 'review_required')),
  attempts               INT NOT NULL DEFAULT 0,
  checks                 INT NOT NULL DEFAULT 0,
  provider_transfer_code TEXT,
  provider_status        TEXT,
  next_check_at          TIMESTAMPTZ,
  created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payouts_run ON payouts (run_id);
CREATE INDEX payouts_due_check ON payouts (next_check_at) WHERE state IN ('provider_pending', 'outcome_unknown');

-- Append-only payout history, one row per thing that happened, in commit order per payout
-- (every writer holds the payout row lock, so seq order equals commit order for one payout).
CREATE TABLE payout_events (
  seq          BIGSERIAL PRIMARY KEY,
  payout_id    TEXT NOT NULL REFERENCES payouts (id),
  kind         TEXT NOT NULL CHECK (kind IN ('reserved', 'submitted', 'outcome', 'consumed', 'released',
                                             'recovered', 'late_outcome', 'reversed')),
  attempt      INT,
  provider_key TEXT,
  sent_terms   JSONB,
  result       TEXT CHECK (result IN ('confirmed', 'rejected', 'unknown')),
  ended_by     TEXT CHECK (ended_by IN ('response', 'timeout', 'connection_lost', 'error_status', 'invalid_response')),
  effect_id    TEXT,
  amount_minor BIGINT,
  occurred_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payout_events_payout ON payout_events (payout_id, seq);

-- Provider state as observed, independent of the business state derived from it.
CREATE TABLE provider_observations (
  id              BIGSERIAL PRIMARY KEY,
  payout_id       TEXT NOT NULL REFERENCES payouts (id),
  origin          TEXT NOT NULL CHECK (origin IN ('submit', 'verify', 'webhook')),
  provider_status TEXT NOT NULL,
  transfer_code   TEXT,
  observed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Double-entry ledger, tenant perspective. Asset-like accounts are debit-normal.
CREATE TABLE ledger_accounts (
  id        TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants (id),
  currency  TEXT NOT NULL,
  kind      TEXT NOT NULL CHECK (kind IN ('available', 'external_clearing', 'payout_reserve', 'paid_out')),
  scope     TEXT NOT NULL,
  UNIQUE (tenant_id, currency, kind, scope)
);

CREATE TABLE ledger_transactions (
  id           TEXT PRIMARY KEY,
  tenant_id    TEXT NOT NULL REFERENCES tenants (id),
  event_type   TEXT NOT NULL,
  business_ref TEXT NOT NULL,
  post_key     TEXT NOT NULL,
  committed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, post_key)
);

CREATE TABLE ledger_entries (
  id             BIGSERIAL PRIMARY KEY,
  transaction_id TEXT NOT NULL REFERENCES ledger_transactions (id),
  account_id     TEXT NOT NULL REFERENCES ledger_accounts (id),
  direction      TEXT NOT NULL CHECK (direction IN ('debit', 'credit')),
  amount_minor   BIGINT NOT NULL CHECK (amount_minor > 0)
);
CREATE INDEX ledger_entries_tx ON ledger_entries (transaction_id);
CREATE INDEX ledger_entries_account ON ledger_entries (account_id);

-- Submission jobs. One row per payout; a retry re-arms the same row.
CREATE TABLE outbox (
  payout_id    TEXT PRIMARY KEY REFERENCES payouts (id),
  tenant_id    TEXT NOT NULL REFERENCES tenants (id),
  available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  lease_until  TIMESTAMPTZ,
  deliveries   INT NOT NULL DEFAULT 0,
  delivered_at TIMESTAMPTZ,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX outbox_ready ON outbox (available_at) WHERE delivered_at IS NULL;

-- Verified provider notifications. dedupe_key makes redelivery a no-op.
CREATE TABLE webhook_inbox (
  id           BIGSERIAL PRIMARY KEY,
  provider     TEXT NOT NULL,
  dedupe_key   TEXT NOT NULL UNIQUE,
  event_type   TEXT NOT NULL,
  reference    TEXT NOT NULL,
  payload      JSONB NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at TIMESTAMPTZ,
  outcome      TEXT,
  failures     INT NOT NULL DEFAULT 0
);
CREATE INDEX webhook_inbox_pending ON webhook_inbox (id) WHERE processed_at IS NULL;

CREATE TABLE reconciliation_runs (
  id           TEXT PRIMARY KEY,
  tenant_id    TEXT NOT NULL REFERENCES tenants (id),
  run_id       TEXT NOT NULL REFERENCES pay_runs (id),
  requested_by TEXT NOT NULL,
  requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  scheduled    INT NOT NULL
);

CREATE TABLE audit_events (
  id             BIGSERIAL PRIMARY KEY,
  tenant_id      TEXT NOT NULL REFERENCES tenants (id),
  aggregate_type TEXT NOT NULL,
  aggregate_id   TEXT NOT NULL,
  action         TEXT NOT NULL,
  actor_id       TEXT NOT NULL,
  reason         TEXT,
  correlation_id TEXT NOT NULL,
  occurred_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose StatementBegin
CREATE FUNCTION forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END
$$;
-- +goose StatementEnd
CREATE TRIGGER ledger_entries_append_only BEFORE UPDATE OR DELETE ON ledger_entries FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER ledger_transactions_append_only BEFORE UPDATE OR DELETE ON ledger_transactions FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER payout_events_append_only BEFORE UPDATE OR DELETE ON payout_events FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER audit_events_append_only BEFORE UPDATE OR DELETE ON audit_events FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- Every ledger transaction balances, checked at commit once all its entries exist.
-- +goose StatementBegin
CREATE FUNCTION check_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  debits  BIGINT;
  credits BIGINT;
BEGIN
  SELECT coalesce(sum(amount_minor) FILTER (WHERE direction = 'debit'), 0),
         coalesce(sum(amount_minor) FILTER (WHERE direction = 'credit'), 0)
    INTO debits, credits
    FROM ledger_entries WHERE transaction_id = NEW.transaction_id;
  IF debits <> credits THEN
    RAISE EXCEPTION 'unbalanced ledger transaction % (debit %, credit %)', NEW.transaction_id, debits, credits;
  END IF;
  RETURN NULL;
END
$$;
-- +goose StatementEnd
CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_entries
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_balanced();

-- +goose Down
DROP TABLE audit_events, reconciliation_runs, webhook_inbox, outbox, ledger_entries, ledger_transactions,
  ledger_accounts, provider_observations, payout_events, payouts, pay_run_items, pay_run_approvals, pay_runs,
  recipients, workers, commands, tenants;
DROP FUNCTION check_balanced();
DROP FUNCTION forbid_mutation();
