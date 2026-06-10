drop trigger if exists update_outbox_verifications_updated_on on outbox_verifications;
drop index if exists idx_outbox_verifications_cleanup;
drop index if exists idx_outbox_verifications_pending_retry;
drop table if exists outbox_verifications;