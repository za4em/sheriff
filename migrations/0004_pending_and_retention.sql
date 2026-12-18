CREATE INDEX decisions_pending_idx ON decisions (updated_at) WHERE status = 'pending';
