drop index if exists idx_verifications_user_ext_id_provider_type_target_id_pending;
drop index if exists idx_verifications_user_ext_id;
drop index if exists idx_verifications_created_at_id;

drop trigger if exists update_verifications_updated_on on verifications;

drop table if exists verifications;