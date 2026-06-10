package pgsql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

func Test_outboxSource_GetPendingEvents(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx          context.Context
		limit        int
		attemptLimit int
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()
	testPayload := []byte(`{"key":"value"}`)

	cols := []string{
		"id",
		"event_type",
		"payload",
		"status",
		"attempts",
		"next_retry_at",
		"sent_at",
		"created_at",
		"updated_at",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) ([]*entity.OutboxEvent, error)
	}{
		{
			name: "failed to begin transaction",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				f.db.ExpectBegin().WillReturnError(testErr)

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", testErr)
			},
		},
		{
			name: "failed to query pending events",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", testErr)
			},
		},
		{
			name: "failed to scan row",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				r := sqlmock.NewRows(cols).AddRow(
					"invalid-uuid",
					"testEventType",
					testPayload,
					1,
					0,
					nil,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: %w", errors.New(`sql: Scan error on column index 0, name "id": Scan: invalid UUID length: 12`))
			},
		},
		{
			name: "rows error",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testEventType",
					testPayload,
					1,
					0,
					nil,
					nil,
					testTime,
					nil,
				).RowError(0, testErr)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: rows error: %w", testErr)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testEventType",
					testPayload,
					1,
					0,
					nil,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectCommit().WillReturnError(testErr)

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: commit error: %w", testErr)
			},
		},
		{
			name: "failed to unmarshal payload",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testEventType",
					[]byte(`invalid-json`),
					1,
					0,
					nil,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return nil, fmt.Errorf("outboxSource.GetPendingEvents: outboxEventRaws.toEntities: outboxEventRaw.toEntity: unmarshal payload (id=%s): %w", testUUID, errors.New(`invalid character 'i' looking for beginning of value`))
			},
		},
		{
			name: "correct",
			args: args{
				ctx:          testCtx,
				limit:        10,
				attemptLimit: 3,
			},
			want: func(a args, f fields) ([]*entity.OutboxEvent, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testEventType",
					testPayload,
					1,
					0,
					nil,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						entity.EventStatusPending,
						a.attemptLimit,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectCommit()

				return []*entity.OutboxEvent{
					{
						ID:          testUUID,
						EventType:   "testEventType",
						Payload:     map[string]any{"key": "value"},
						Status:      entity.EventStatusPending,
						Attempts:    0,
						NextRetryAt: nil,
						SentAt:      nil,
						CreatedAt:   testTime,
						UpdatedAt:   nil,
					},
				}, nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expected, expectedErr := tt.want(tt.args, f)
			actual, actualErr := source.GetPendingEvents(tt.args.ctx, tt.args.limit, tt.args.attemptLimit)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
				assert.Nil(t, actual)
			} else {
				assert.Equal(t, expected, actual)
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_outboxSource_UpdateToSentEvent(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx     context.Context
		eventID uuid.UUID
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to update to sent event",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusSent,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnError(testErr)

				return fmt.Errorf("outboxSource.UpdateToSentEvent: %w", testErr)
			},
		},
		{
			name: "failed to rows affected",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusSent,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.ResultNoRows)

				return fmt.Errorf("outboxSource.MarkAsSent: rows affected: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "lock expired",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusSent,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(0))

				return fmt.Errorf("outboxSource.UpdateToSentEvent (id=%s): %w", a.eventID, ErrLockExpired)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusSent,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(1))

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToSentEvent(tt.args.ctx, tt.args.eventID)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_outboxSource_UpdateToFailedEvent(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx     context.Context
		eventID uuid.UUID
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to update to failed event",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnError(testErr)

				return fmt.Errorf("outboxSource.UpdateToFailedEvent: %w", testErr)
			},
		},
		{
			name: "failed to rows affected",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.ResultNoRows)

				return fmt.Errorf("outboxSource.UpdateToFailedEvent: rows affected: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "lock expired",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(0))

				return fmt.Errorf("outboxSource.UpdateToFailedEvent (id=%s): %w", a.eventID, ErrLockExpired)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:     testCtx,
				eventID: testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(1))

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToFailedEvent(tt.args.ctx, tt.args.eventID)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_outboxSource_UpdateEventAttempt(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx          context.Context
		eventID      uuid.UUID
		nextRetryAt  time.Duration
		attemptLimit int
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to update event attempt",
			args: args{
				ctx:          testCtx,
				eventID:      testUUID,
				nextRetryAt:  time.Minute,
				attemptLimit: 3,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						a.attemptLimit,
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnError(testErr)

				return fmt.Errorf("outboxSource.UpdateEventAttempt: %w", testErr)
			},
		},
		{
			name: "failed to rows affected",
			args: args{
				ctx:          testCtx,
				eventID:      testUUID,
				nextRetryAt:  time.Minute,
				attemptLimit: 3,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						a.attemptLimit,
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.ResultNoRows)

				return fmt.Errorf("outboxSource.UpdateEventAttempt: rows affected: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "lock expired",
			args: args{
				ctx:          testCtx,
				eventID:      testUUID,
				nextRetryAt:  time.Minute,
				attemptLimit: 3,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						a.attemptLimit,
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(0))

				return fmt.Errorf("outboxSource.UpdateEventAttempt (id=%s): %w", a.eventID, ErrLockExpired)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:          testCtx,
				eventID:      testUUID,
				nextRetryAt:  time.Minute,
				attemptLimit: 3,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("update (.*)").
					WithArgs(
						sqlmock.AnyArg(),
						a.attemptLimit,
						entity.EventStatusFailed,
						a.eventID.String(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(1))

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateEventAttempt(tt.args.ctx, tt.args.eventID, tt.args.nextRetryAt, tt.args.attemptLimit)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_outboxSource_DeleteCompletedOutboxEvents(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx      context.Context
		limit    int
		interval time.Duration
	}

	testCtx := context.TODO()
	testErr := errors.New("test error")

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to delete completed outbox events",
			args: args{
				ctx:      testCtx,
				limit:    10,
				interval: time.Hour,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(
						entity.EventStatusSent,
						entity.EventStatusFailed,
						sqlmock.AnyArg(),
						a.limit,
					).
					WillReturnError(testErr)

				return fmt.Errorf("outboxSource.DeleteSentOutboxEvents: %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:      testCtx,
				limit:    10,
				interval: time.Hour,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(
						entity.EventStatusSent,
						entity.EventStatusFailed,
						sqlmock.AnyArg(),
						a.limit,
					).
					WillReturnResult(driver.RowsAffected(1))

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.DeleteCompletedOutboxEvents(tt.args.ctx, tt.args.limit, tt.args.interval)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_outboxSource_DeleteEventsByIDs(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx context.Context
		ids []uuid.UUID
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to delete from outbox_verifications",
			args: args{
				ctx: testCtx,
				ids: []uuid.UUID{testUUID},
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(pq.Array(a.ids)).
					WillReturnError(testErr)

				return fmt.Errorf("outboxSource.DeleteEventsByIDs: %w", testErr)
			},
		},
		{
			name: "failed to rows affected",
			args: args{
				ctx: testCtx,
				ids: []uuid.UUID{testUUID},
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(pq.Array(a.ids)).
					WillReturnResult(driver.ResultNoRows)

				return fmt.Errorf("outboxSource.DeleteEventsByIDs: failed to rows affected: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "no rows affected",
			args: args{
				ctx: testCtx,
				ids: []uuid.UUID{testUUID},
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(pq.Array(a.ids)).
					WillReturnResult(driver.RowsAffected(0))

				return ErrRowsNotAffected
			},
		},
		{
			name: "correct",
			args: args{
				ctx: testCtx,
				ids: []uuid.UUID{testUUID},
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(pq.Array(a.ids)).
					WillReturnResult(driver.RowsAffected(1))

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer db.Close()

			ctrl := gomock.NewController(t)
			f := fields{
				db:     mock,
				logger: tools.NewMockLogger(ctrl),
			}

			source := NewOutboxSource("1", sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.DeleteEventsByIDs(tt.args.ctx, tt.args.ids)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}
