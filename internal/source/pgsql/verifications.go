package pgsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"go.uber.org/zap"
)

type verificationsSource struct {
	db     *sqlx.DB
	logger tools.Logger
}

func NewVerificationsSource(
	db *sqlx.DB,
	logger tools.Logger,
) *verificationsSource {
	return &verificationsSource{
		db:     db,
		logger: logger,
	}
}

// Create - в рамках одной транзакции создает запись в таблице verifications и ивент в outbox_verifications,
//
//	возвращает идентификатор новой записи.
func (v *verificationsSource) Create(ctx context.Context, verification *dto.NewVerification, eventType string) (uuid.UUID, error) {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.Create: failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	var id uuid.UUID

	err = tx.QueryRowxContext(dbCtx,
		`
			insert into verifications (
				user_ext_id,
				provider_type,
				target,
				secret,
				status,
				expires_at
			) values ($1, $2, $3, $4, $5, $6)
			returning id;
		`,
		verification.UserExtID,
		verification.ProviderType,
		verification.Target,
		verification.Secret,
		entity.VerificationStatusPending,
		verification.ExpiresAt,
	).Scan(&id)
	if err != nil {
		var pgErr *pq.Error
		if errors.As(err, &pgErr) {
			if pgErr.Code == "23505" {
				return uuid.Nil, fmt.Errorf("verificationsSource.Create: %w", shared.ErrAlreadyExists)
			}
		}
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: %w", err)
	}

	resultOutbox, err := tx.ExecContext(
		dbCtx,
		`
			insert into outbox_verifications (event_type, payload, status)
			values (
				$1,
				jsonb_build_object(
					'verification_id', $2::text,
					'user_ext_id',     $3::text,
					'provider_type',   $4::text,
					'target_value',    $5::text,
					'secret',          $6::text,
					'expires_at',      $7::timestamptz
				),
				$8
			);
		`,
		eventType,
		id.String(),
		verification.UserExtID,
		verification.ProviderType.String(),
		verification.Target,
		verification.Secret,
		verification.ExpiresAt,
		entity.EventStatusPending,
	)
	if err != nil {
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: insert outbox %w", err)
	}

	rowsAffected, err := resultOutbox.RowsAffected()
	if err != nil {
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: RowsAffected outbox error: %w", err)
	}

	if rowsAffected == 0 {
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: RowsAffected outbox error: %w", ErrRowsNotAffected)
	}

	if err = tx.Commit(); err != nil {
		return uuid.Nil, fmt.Errorf("verificationsSource.Create: commit error %w", err)
	}

	return id, nil
}

// UpdateToPendingVerification - атомарно обновляет статус верификации(если ее текущий статус не равен pending, verified) на pending, секрет и время истечения в таблице verifications,
//
//	так же записывает событие в outbox_verifications
func (v *verificationsSource) UpdateToPendingVerification(ctx context.Context, verificationUpdate *dto.RetryVerification, eventType string) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToPendingVerification: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.UpdateToPendingVerification: failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	var verificationRow verificationRow

	err = tx.GetContext(dbCtx,
		&verificationRow,
		`
			update verifications
			set
				secret = $1,
				status = $2,
				expires_at = $3
			where
				id = $4
				and status not in($5,$6)
			returning
				id,
				user_ext_id,
				provider_type,
				target;
		`,
		verificationUpdate.Secret,
		entity.VerificationStatusPending,
		verificationUpdate.ExpiresAt,
		verificationUpdate.ID,
		entity.VerificationStatusVerified,
		entity.VerificationStatusPending,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("verificationSource.UpdateToPendingVerification: failed to update verification %w", ErrVerificaionRetry)
		}
		return fmt.Errorf("verificationSource.UpdateToPendingVerification: failed to update verification %w", err)
	}

	_, err = tx.ExecContext(
		dbCtx,
		`
			insert into outbox_verifications (event_type, payload, status)
			values (
				$1,
				jsonb_build_object(
					'verification_id', $2::text,
					'user_ext_id',     $3::text,
					'provider_type',   $4::text,
					'target_value',    $5::text,
					'secret',          $6::text,
					'expires_at',      $7::timestamptz
				),
				$8
			);
		`,
		eventType,
		verificationUpdate.ID.String(),
		verificationRow.UserExtID,
		providerTypeToString(entity.ProviderType(verificationRow.ProviderType)),
		verificationRow.Target,
		verificationUpdate.Secret,
		verificationUpdate.ExpiresAt,
		entity.EventStatusPending,
	)
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToPendingVerification: insert outbox %w", err)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return fmt.Errorf("verificationsSource.UpdateToPendingVerification: commit error %w", errCommit)
	}

	return nil
}

// DeleteOldVerifications - Удаляет записи из verifications с финальными статусами (verified, expired, failed),
// созданные раньше чем retentionPeriod назад. Лимит на удаление за один вызов — limit записей.
func (v *verificationsSource) DeleteOldVerifications(ctx context.Context, limit int, interval time.Duration) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	_, err := v.db.ExecContext(
		dbCtx,
		`
			delete from verifications
			where id in (
				select id
				from verifications
				where
					status     in ($1, $2, $3)
					and created_at < $4
				order by created_at
				limit $5
			);
		`,
		entity.VerificationStatusVerified,
		entity.VerificationStatusExpired,
		entity.VerificationStatusFailed,
		time.Now().Add(-interval),
		limit,
	)
	if err != nil {
		return fmt.Errorf("verificationsSource.DeleteOldVerifications: %w", err)
	}

	return nil
}

// UpdateToExpiredVerifications - атомарно меняет статус истекшим верификацям в verifications,
//
//	так же записываются события в outbox_verifications
func (v *verificationsSource) UpdateToExpiredVerifications(ctx context.Context, limit int) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.UpdateToExpiredVerifications failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	rows, err := tx.QueryxContext(dbCtx,
		`
			update verifications
			set
				status = $1
			where id in (
				select id
				from verifications
				where
					status = $2
					and expires_at < now()
				order by created_at
				limit $3
				for update skip locked
			)
			returning
				id,
				user_ext_id,
				provider_type,
				target,
				expires_at;
		`,
		entity.VerificationStatusExpired,
		entity.VerificationStatusPending,
		limit,
	)
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", err)
	}
	defer rows.Close()

	var expiredVerifications verificationsRow

	for rows.Next() {
		var row verificationRow
		if err = rows.StructScan(&row); err != nil {
			return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", err)
		}

		expiredVerifications = append(expiredVerifications, &row)
	}

	if err = rows.Err(); err != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: rows error: %w", err)
	}

	if len(expiredVerifications) == 0 {
		if errCommit := tx.Commit(); errCommit != nil {
			return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: commit error %w", errCommit)
		}
		return nil
	}

	// Запись событий в outbox посредством unnest

	ids := make([]uuid.UUID, len(expiredVerifications))
	userExtIDs := make([]string, len(expiredVerifications))
	providerTypes := make([]string, len(expiredVerifications))
	targets := make([]string, len(expiredVerifications))
	expiresAts := make([]*time.Time, len(expiredVerifications))

	for i, row := range expiredVerifications {
		expiresAt := row.ExpiresAt
		ids[i] = row.ID
		userExtIDs[i] = row.UserExtID
		providerTypes[i] = providerTypeToString(entity.ProviderType(row.ProviderType))
		targets[i] = row.Target
		expiresAts[i] = &expiresAt
	}

	resultOutbox, err := tx.ExecContext(
		dbCtx,
		`
			insert into outbox_verifications (event_type, payload, status)
			select
				'verification.expired',
				jsonb_build_object(
					'verification_id', v.id::text,
					'user_ext_id',     v.user_ext_id::text,
					'provider_type',   v.provider_type::text,
					'target_value',    v.target::text,
					'expired_at',      v.expires_at::timestamptz
				),
				$1
			from unnest(
				$2::text[],
				$3::text[],
				$4::text[],
				$5::text[],
				$6::timestamptz[]
			) as v(id, user_ext_id, provider_type, target, expires_at);
		`,
		entity.EventStatusPending,
		pq.Array(ids),
		pq.Array(userExtIDs),
		pq.Array(providerTypes),
		pq.Array(targets),
		pq.Array(expiresAts),
	)

	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: insert outbox %w", err)
	}

	rowsAffected, err := resultOutbox.RowsAffected()
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: RowsAffected outbox error: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: RowsAffected outbox error: %w", ErrRowsNotAffected)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: commit error %w", errCommit)
	}

	return nil
}

// UpdateToFailedVerification - атомарно меняет статус верификации на failed в verifications,
//
//	так же записывается событие в outbox_verifications
func (v *verificationsSource) UpdateToFailedVerification(ctx context.Context, id uuid.UUID, reason string) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.UpdateToFailedVerification failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	var verificationRow verificationRow

	err = tx.QueryRowxContext(dbCtx,
		`
			update verifications
			set
				status = $1
			where 
				id = $2
				and status = $3
			returning
				id,
				user_ext_id,
				provider_type,
				target;
		`,
		entity.VerificationStatusFailed,
		id,
		entity.VerificationStatusPending,
	).StructScan(&verificationRow)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("verificationsSource.UpdateToFailedVerification: %w", ErrRowsNotAffected)
		}
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: QueryRowxContext verifications error: %w", err)
	}

	resultOutbox, err := tx.ExecContext(
		dbCtx,
		`
			insert into outbox_verifications (event_type, payload, status)
			values (
				'verification.failed',
				jsonb_build_object(
					'verification_id', $1::text,
					'user_ext_id',     $2::text,
					'provider_type',   $3::text,
					'target_value',    $4::text,
					'reason',      	   $5::text
				),
				$6
			);
		`,
		verificationRow.ID.String(),
		verificationRow.UserExtID,
		providerTypeToString(entity.ProviderType(verificationRow.ProviderType)),
		verificationRow.Target,
		reason,
		entity.EventStatusPending,
	)
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: exec outbox error: %w", err)
	}

	rowsAffected, err := resultOutbox.RowsAffected()
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: RowsAffected outbox error: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: RowsAffected outbox error: %w", ErrRowsNotAffected)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return fmt.Errorf("verificationsSource.UpdateToFailedVerification: commit error %w", errCommit)
	}

	return nil
}

// UpdateToVerifiedVerification - атомарно меняет статус верификации на verified в verifications,
//
//	так же записывается событие в outbox_verifications
func (v *verificationsSource) UpdateToVerifiedVerification(ctx context.Context, id uuid.UUID) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.UpdateToVerifiedVerification failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	var verificationRow verificationRow

	err = tx.QueryRowxContext(dbCtx,
		`
			update verifications
			set
				status = $1,
				verified_at = now()
			where id = $2
				and status = $3
			returning
				id,
				user_ext_id,
				provider_type,
				verified_at,
				target;
		`,
		entity.VerificationStatusVerified,
		id,
		entity.VerificationStatusPending,
	).StructScan(&verificationRow)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: %w", shared.ErrNotFound)
		}
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: QueryRowxContext verifications error: %w", err)
	}

	resultOutbox, err := tx.ExecContext(
		dbCtx,
		`
			insert into outbox_verifications (event_type, payload, status)
			values (
				'verification.verified',
				jsonb_build_object(
					'verification_id', $1::text,
					'user_ext_id',     $2::text,
					'provider_type',   $3::text,
					'target_value',    $4::text,
					'verified_at',     $5::timestamptz
				),
				$6
			);
		`,
		verificationRow.ID.String(),
		verificationRow.UserExtID,
		providerTypeToString(entity.ProviderType(verificationRow.ProviderType)),
		verificationRow.Target,
		verificationRow.VerifiedAt,
		entity.EventStatusPending,
	)
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: exec outbox error: %w", err)
	}

	rowsAffected, err := resultOutbox.RowsAffected()
	if err != nil {
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: RowsAffected outbox error: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: RowsAffected outbox error: %w", ErrRowsNotAffected)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: commit error %w", errCommit)
	}

	return nil

}

// GetByID получение верификации по идентификатору
func (v *verificationsSource) GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error) {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	verificationRow := new(verificationRow)

	if err := v.db.GetContext(
		dbCtx,
		verificationRow,
		`
			select
				id,
				user_ext_id,
				provider_type,
				target,
				secret,
				status,
				expires_at,
				verified_at,
				created_at,
				updated_at
			from verifications
			where
				id = $1;
		`,
		id,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("verificationSource.GetByID: %w", shared.ErrNotFound)
		}
		return nil, fmt.Errorf("verificationSource.GetByID: %w", err)
	}

	return verificationRow.toEntity(), nil
}

func (v *verificationsSource) Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error) {
	if filters == nil || filters.Filters == nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: %w", shared.ErrEmptyInput)
	}

	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	var (
		limit  = DefaultVerificationFilterLimit
		offset int
	)

	if filters.Pagination != nil {
		if filters.Pagination.Limit > 0 {
			limit = filters.Pagination.Limit
		}
		if filters.Pagination.Offset > 0 {
			offset = filters.Pagination.Offset
		}
	}

	tx, err := v.db.BeginTxx(dbCtx, &sql.TxOptions{
		ReadOnly: true,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: begin tx: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				v.logger.Error(
					"verificationsSource.Filter: failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	var total int
	err = tx.QueryRowxContext(
		dbCtx,
		`
			select count(*)
			from verifications
			where
				($1::uuid[]     is null or id            = any($1::uuid[]))
				and ($2::text[]     is null or user_ext_id   = any($2::text[]))
				and ($3::text[]     is null or target        = any($3::text[]))
				and ($4::smallint[] is null or status        = any($4::smallint[]))
				and ($5::smallint   is null or provider_type = $5::smallint);
		`,
		pq.Array(filters.Filters.IDs),
		pq.Array(filters.Filters.ExtIDs),
		pq.Array(filters.Filters.Targets),
		pq.Array(filters.Filters.Statuses),
		filters.Filters.ProviderType,
	).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: count query: %w", err)
	}

	if total == 0 {
		if err = tx.Commit(); err != nil {
			return nil, 0, fmt.Errorf("verificationsSource.Filter: commit: %w", err)
		}
		return nil, 0, nil
	}

	rows, err := tx.QueryxContext(
		dbCtx,
		`
			select
				id,
				user_ext_id,
				provider_type,
				target,
				secret,
				status,
				expires_at,
				verified_at,
				created_at,
				updated_at
			from verifications
			where
				($1::uuid[]     is null or id            = any($1::uuid[]))
				and ($2::text[]     is null or user_ext_id   = any($2::text[]))
				and ($3::text[]     is null or target        = any($3::text[]))
				and ($4::smallint[] is null or status        = any($4::smallint[]))
				and ($5::smallint   is null or provider_type = $5::smallint)
			order by created_at asc, id asc
			limit  $6
			offset $7;
		`,
		pq.Array(filters.Filters.IDs),
		pq.Array(filters.Filters.ExtIDs),
		pq.Array(filters.Filters.Targets),
		pq.Array(filters.Filters.Statuses),
		filters.Filters.ProviderType,
		limit,
		offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: query: %w", err)
	}
	defer rows.Close()

	var result []*entity.Verification

	for rows.Next() {
		var row verificationRow
		if err = rows.StructScan(&row); err != nil {
			return nil, 0, fmt.Errorf("verificationsSource.Filter: scan: %w", err)
		}
		result = append(result, row.toEntity())
	}

	if err = rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: rows error: %w", err)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return nil, 0, fmt.Errorf("verificationsSource.Filter: commit: %w", errCommit)
	}

	return result, total, nil
}
