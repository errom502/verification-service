package pgsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"go.uber.org/zap"
)

// ErrLockExpired возвращается когда locked_until истёк или запись перехвачена другим воркером.
// Не является фатальной ошибкой — usecase должен логировать как warning и продолжать работу.
var ErrLockExpired = errors.New("lock expired or stolen by another worker")

type outboxSource struct {
	instance string
	db       *sqlx.DB
	logger   tools.Logger
}

func NewOutboxSource(
	instance string,
	db *sqlx.DB,
	logger tools.Logger,

) *outboxSource {
	return &outboxSource{
		db:       db,
		instance: instance,
		logger:   logger,
	}
}

// GetPendingEvents - в рамках одной транзакции:
//
//	получает доступные записи из бд, для записей меняет значения locked_by, locked_until
func (o *outboxSource) GetPendingEvents(ctx context.Context, limit int, attemptLimit int) ([]*entity.OutboxEvent, error) {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	tx, err := o.db.BeginTxx(dbCtx, &sql.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", err)
	}

	defer func() {
		if err != nil {
			if errTx := tx.Rollback(); errTx != nil {
				o.logger.Error(
					"outboxSource.GetPendingEvents: failed to rollback transaction",
					zap.Error(errTx),
				)
			}
		}
	}()

	lockedUntil := time.Now().Add(lockUntilInterval)

	rows, err := tx.QueryxContext(
		dbCtx,
		`
			update outbox_verifications
			set
				locked_by = $1,
				locked_until = $2
			where id in (
				select 
					id
				from outbox_verifications
				where
					status = $3
					and attempts < $4
					and (next_retry_at is null or next_retry_at <= now())
					and (locked_until is null or locked_until <= now())
				order by created_at
				limit $5
				for update skip locked
			)
			returning 
				id,
				event_type,
				payload,
				status,
				attempts,
				next_retry_at,
				sent_at,
				created_at,
				updated_at;
		`,
		o.instance,
		lockedUntil,
		entity.EventStatusPending,
		attemptLimit,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", err)
	}
	defer rows.Close()

	var result outboxEventRaws

	for rows.Next() {
		var raw outboxEventRaw
		if err := rows.StructScan(&raw); err != nil {
			return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", err)
		}
		result = append(result, &raw)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("outboxSource.GetPendingEvents: rows error: %w", err)
	}

	outboxEvents, err := result.toEntities()
	if err != nil {
		return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", err)
	}

	if errCommit := tx.Commit(); errCommit != nil {
		return nil, fmt.Errorf("outboxSource.GetPendingEvents: commit error: %w", errCommit)
	}

	return outboxEvents, nil

}

// UpdateToSentEvent - обновляет запись outbox после успешной отправки события. Выполняется если:
//   - запись всё ещё захвачена текущим воркером
//   - время блокировки locked_until ещё не истекло
func (o *outboxSource) UpdateToSentEvent(ctx context.Context, eventID uuid.UUID) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	result, err := o.db.ExecContext(
		dbCtx,
		`
			update outbox_verifications
			set
				status = $1,
				sent_at = now(),
				locked_until = null,
				locked_by = null
			where 
				id = $2
				and locked_by = $3
				and locked_until > now();
		`,
		entity.EventStatusSent,
		eventID.String(),
		o.instance,
	)

	if err != nil {
		return fmt.Errorf("outboxSource.UpdateToSentEvent: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("outboxSource.MarkAsSent: rows affected: %w", err)
	}

	if rows == 0 {
		return fmt.Errorf("outboxSource.UpdateToSentEvent (id=%s): %w", eventID, ErrLockExpired)
	}

	return nil
}

// UpdateToFailedEvent - обновляет запись outbox меняя статус на failed. Выполняется если:
//   - запись всё ещё захвачена текущим воркером
//   - время блокировки locked_until ещё не истекло
func (o *outboxSource) UpdateToFailedEvent(ctx context.Context, eventID uuid.UUID) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	result, err := o.db.ExecContext(
		dbCtx,
		`
			update outbox_verifications
			set
				status = $1,
				locked_until = null,
				locked_by = null
			where 
				id = $2
				and locked_by = $3
				and locked_until > now();
		`,
		entity.EventStatusFailed,
		eventID.String(),
		o.instance,
	)

	if err != nil {
		return fmt.Errorf("outboxSource.UpdateToFailedEvent: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("outboxSource.UpdateToFailedEvent: rows affected: %w", err)
	}

	if rows == 0 {
		return fmt.Errorf("outboxSource.UpdateToFailedEvent (id=%s): %w", eventID, ErrLockExpired)
	}

	return nil
}

// UpdateEventAttempt - обновляет запись outbox, меняя attempts, next_retry_at, status = failed если попытка превышает лимит.
//   - запись всё ещё захвачена текущим воркером
//   - время блокировки locked_until ещё не истекло
func (o *outboxSource) UpdateEventAttempt(ctx context.Context, eventID uuid.UUID, nextRetryAt time.Duration, attemptLimit int) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	result, err := o.db.ExecContext(
		dbCtx,
		`
			update outbox_verifications
			set
				attempts = attempts + 1,
				next_retry_at = $1,
				locked_until = null,
				locked_by = null,
				status = case
					when attempts + 1 >= $2 
						then $3
					else status 
				end
			where 
				id = $4
				and locked_by = $5
				and locked_until > now();
		`,
		time.Now().Add(nextRetryAt),
		attemptLimit,
		entity.EventStatusFailed,
		eventID.String(),
		o.instance,
	)
	if err != nil {
		return fmt.Errorf("outboxSource.UpdateEventAttempt: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("outboxSource.UpdateEventAttempt: rows affected: %w", err)
	}

	if rows == 0 {
		return fmt.Errorf("outboxSource.UpdateEventAttempt (id=%s): %w", eventID, ErrLockExpired)
	}

	return nil
}

// DeleteCompletedOutboxEvents - удаляет записи из outbox_verifications со статусами sent и failed,
//
//	созданные раньше чем interval назад. Лимит на удаление за один вызов — limit записей.
func (o *outboxSource) DeleteCompletedOutboxEvents(ctx context.Context, limit int, interval time.Duration) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	_, err := o.db.ExecContext(
		dbCtx,
		`
			delete from outbox_verifications
			where id in (
				select id
				from outbox_verifications
				where
					status in ($1, $2)
					and created_at < $3
				order by created_at
				limit $4
			);
		`,
		entity.EventStatusSent,
		entity.EventStatusFailed,
		time.Now().Add(-interval),
		limit,
	)
	if err != nil {
		return fmt.Errorf("outboxSource.DeleteSentOutboxEvents: %w", err)
	}

	return nil
}

// DeleteEventsByIDs - удаляет записи из outbox_verifications по списку id.
func (o *outboxSource) DeleteEventsByIDs(ctx context.Context, ids []uuid.UUID) error {
	dbCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	result, err := o.db.ExecContext(dbCtx,
		`
			delete from outbox_verifications
			where id in($1);
		`,
		pq.Array(ids),
	)
	if err != nil {
		return fmt.Errorf("outboxSource.DeleteEventsByIDs: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("outboxSource.DeleteEventsByIDs: failed to rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return ErrRowsNotAffected
	}

	return nil
}
