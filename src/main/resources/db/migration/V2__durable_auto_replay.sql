-- Auto-replay used to live in an in-memory ScheduledExecutor, so it was lost on
-- restart and could loop forever. It is now a persisted schedule that a poller
-- claims with FOR UPDATE SKIP LOCKED, with a cap on attempts.
ALTER TABLE webhook_deliveries
    ADD COLUMN IF NOT EXISTS next_auto_replay_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS auto_replay_count   INT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_deliveries_auto_replay_due
    ON webhook_deliveries (next_auto_replay_at)
    WHERE next_auto_replay_at IS NOT NULL;
