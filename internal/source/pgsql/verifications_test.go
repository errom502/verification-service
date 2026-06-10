package pgsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

func Test_verificationsSource_UpdateToPendingVerification(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx                context.Context
		verificationUpdate *dto.RetryVerification
		eventType          string
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"target",
	}

	testVerificationUpdate := &dto.RetryVerification{
		ID:        testUUID,
		Secret:    "testSecret",
		ExpiresAt: testTime,
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to begin transaction",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToPendingVerification: %w", testErr)
			},
		},
		{
			name: "not found",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						a.verificationUpdate.Secret,
						entity.VerificationStatusPending,
						a.verificationUpdate.ExpiresAt,
						a.verificationUpdate.ID,
						entity.VerificationStatusVerified,
						entity.VerificationStatusPending,
					).
					WillReturnError(sql.ErrNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationSource.UpdateToPendingVerification: failed to update verification %w", ErrVerificaionRetry)
			},
		},
		{
			name: "failed to update verification",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						a.verificationUpdate.Secret,
						entity.VerificationStatusPending,
						a.verificationUpdate.ExpiresAt,
						a.verificationUpdate.ID,
						entity.VerificationStatusVerified,
						entity.VerificationStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationSource.UpdateToPendingVerification: failed to update verification %w", testErr)
			},
		},
		{
			name: "failed to insert outbox",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						a.verificationUpdate.Secret,
						entity.VerificationStatusPending,
						a.verificationUpdate.ExpiresAt,
						a.verificationUpdate.ID,
						entity.VerificationStatusVerified,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						a.eventType,
						a.verificationUpdate.ID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.verificationUpdate.Secret,
						a.verificationUpdate.ExpiresAt,
						entity.EventStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToPendingVerification: insert outbox %w", testErr)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						a.verificationUpdate.Secret,
						entity.VerificationStatusPending,
						a.verificationUpdate.ExpiresAt,
						a.verificationUpdate.ID,
						entity.VerificationStatusVerified,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						a.eventType,
						a.verificationUpdate.ID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.verificationUpdate.Secret,
						a.verificationUpdate.ExpiresAt,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToPendingVerification: commit error %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:                testCtx,
				verificationUpdate: testVerificationUpdate,
				eventType:          "testEventType",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						a.verificationUpdate.Secret,
						entity.VerificationStatusPending,
						a.verificationUpdate.ExpiresAt,
						a.verificationUpdate.ID,
						entity.VerificationStatusVerified,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						a.eventType,
						a.verificationUpdate.ID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.verificationUpdate.Secret,
						a.verificationUpdate.ExpiresAt,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit()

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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToPendingVerification(tt.args.ctx, tt.args.verificationUpdate, tt.args.eventType)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_verificationsSource_DeleteOldVerifications(t *testing.T) {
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
			name: "failed to delete old verifications",
			args: args{
				ctx:      testCtx,
				limit:    10,
				interval: time.Hour,
			},
			want: func(a args, f fields) error {
				f.db.ExpectExec("delete (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						entity.VerificationStatusExpired,
						entity.VerificationStatusFailed,
						sqlmock.AnyArg(),
						a.limit,
					).
					WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.DeleteOldVerifications: %w", testErr)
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
						entity.VerificationStatusVerified,
						entity.VerificationStatusExpired,
						entity.VerificationStatusFailed,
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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.DeleteOldVerifications(tt.args.ctx, tt.args.limit, tt.args.interval)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_verificationsSource_UpdateToExpiredVerifications(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx   context.Context
		limit int
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"target",
		"expires_at",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to begin transaction",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", testErr)
			},
		},
		{
			name: "failed to query expired verifications",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", testErr)
			},
		},
		{
			name: "failed to scan row",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					"invalid-uuid",
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: %w", errors.New(`sql: Scan error on column index 0, name "id": Scan: invalid UUID length: 12`))
			},
		},
		{
			name: "rows error",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				).RowError(0, testErr)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: rows error: %w", testErr)
			},
		},
		{
			name: "correct with empty result",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectCommit()

				return nil
			},
		},
		{
			name: "failed to commit on empty result",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectCommit().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: commit error %w", testErr)
			},
		},
		{
			name: "failed to insert outbox",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						entity.EventStatusPending,
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: insert outbox %w", testErr)
			},
		},
		{
			name: "failed to rows affected outbox",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						entity.EventStatusPending,
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.ResultNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: RowsAffected outbox error: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "no rows affected outbox",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						entity.EventStatusPending,
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(0))
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: RowsAffected outbox error: %w", ErrRowsNotAffected)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						entity.EventStatusPending,
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToExpiredVerifications: commit error %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:   testCtx,
				limit: 10,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					testTime,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusExpired,
						entity.VerificationStatusPending,
						a.limit,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						entity.EventStatusPending,
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
						sqlmock.AnyArg(),
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit()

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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToExpiredVerifications(tt.args.ctx, tt.args.limit)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_verificationsSource_UpdateToFailedVerification(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx    context.Context
		id     uuid.UUID
		reason string
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"target",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to begin transaction",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: %w", testErr)
			},
		},
		{
			name: "not found",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnError(sql.ErrNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: %w", ErrRowsNotAffected)
			},
		},
		{
			name: "failed to query verifications",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: QueryRowxContext verifications error: %w", testErr)
			},
		},
		{
			name: "failed to exec outbox",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.reason,
						entity.EventStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: exec outbox error: %w", testErr)
			},
		},
		{
			name: "failed to rows affected outbox",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.reason,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.ResultNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: RowsAffected outbox error: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "no rows affected outbox",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.reason,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(0))
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: RowsAffected outbox error: %w", ErrRowsNotAffected)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.reason,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToFailedVerification: commit error %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:    testCtx,
				id:     testUUID,
				reason: "testReason",
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusFailed,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						a.reason,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit()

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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToFailedVerification(tt.args.ctx, tt.args.id, tt.args.reason)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_verificationsSource_UpdateToVerifiedVerification(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx context.Context
		id  uuid.UUID
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"verified_at",
		"target",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) error
	}{
		{
			name: "failed to begin transaction",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: %w", testErr)
			},
		},
		{
			name: "not found",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnError(sql.ErrNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: %w", shared.ErrNotFound)
			},
		},
		{
			name: "failed to query verifications",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: QueryRowxContext verifications error: %w", testErr)
			},
		},
		{
			name: "failed to exec outbox",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					&testTime,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						&testTime,
						entity.EventStatusPending,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: exec outbox error: %w", testErr)
			},
		},
		{
			name: "failed to rows affected outbox",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					&testTime,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						&testTime,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.ResultNoRows)
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: RowsAffected outbox error: %w", errors.New("no RowsAffected available after DDL statement"))
			},
		},
		{
			name: "no rows affected outbox",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					&testTime,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						&testTime,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(0))
				f.db.ExpectRollback()

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: RowsAffected outbox error: %w", ErrRowsNotAffected)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					&testTime,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						&testTime,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit().WillReturnError(testErr)

				return fmt.Errorf("verificationsSource.UpdateToVerifiedVerification: commit error %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) error {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					&testTime,
					"testTarget",
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("update (.*)").
					WithArgs(
						entity.VerificationStatusVerified,
						a.id,
						entity.VerificationStatusPending,
					).
					WillReturnRows(r)
				f.db.ExpectExec("insert (.*)").
					WithArgs(
						testUUID.String(),
						"testUserExtID",
						sqlmock.AnyArg(),
						"testTarget",
						&testTime,
						entity.EventStatusPending,
					).
					WillReturnResult(driver.RowsAffected(1))
				f.db.ExpectCommit()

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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expectedErr := tt.want(tt.args, f)
			actualErr := source.UpdateToVerifiedVerification(tt.args.ctx, tt.args.id)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
			} else {
				assert.NoError(t, actualErr)
			}
		})
	}
}

func Test_verificationsSource_GetByID(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx context.Context
		id  uuid.UUID
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"target",
		"secret",
		"status",
		"expires_at",
		"verified_at",
		"created_at",
		"updated_at",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) (*entity.Verification, error)
	}{
		{
			name: "not found",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) (*entity.Verification, error) {
				f.db.ExpectQuery("select (.*)").
					WithArgs(a.id).
					WillReturnError(sql.ErrNoRows)

				return nil, fmt.Errorf("verificationSource.GetByID: %w", shared.ErrNotFound)
			},
		},
		{
			name: "db error",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) (*entity.Verification, error) {
				f.db.ExpectQuery("select (.*)").
					WithArgs(a.id).
					WillReturnError(testErr)

				return nil, fmt.Errorf("verificationSource.GetByID: %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx: testCtx,
				id:  testUUID,
			},
			want: func(a args, f fields) (*entity.Verification, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testExtID",
					1,
					"testTarget",
					"testSecret",
					1,
					testTime,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectQuery("select (.*)").
					WithArgs(a.id).
					WillReturnRows(r)

				return &entity.Verification{
					ID:           testUUID,
					UserExtID:    "testExtID",
					ProviderType: 1,
					Target:       "testTarget",
					Secret:       "testSecret",
					Status:       1,
					UpdatedAt:    nil,
					ExpiresAt:    testTime,
					VerifiedAt:   nil,
					CreatedAt:    testTime,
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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expected, expectedErr := tt.want(tt.args, f)
			actual, actualErr := source.GetByID(tt.args.ctx, tt.args.id)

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

func Test_verificationsSource_Filter(t *testing.T) {
	type fields struct {
		db     sqlmock.Sqlmock
		logger *tools.MockLogger
	}

	type args struct {
		ctx     context.Context
		filters *dto.FilterVerifications
	}

	testCtx := context.TODO()
	testUUID := uuid.New()
	testErr := errors.New("test error")
	testTime := time.Now()

	providerType := entity.ProviderTypeEmail

	testFilters := &dto.FilterVerifications{
		Filters: &dto.Filters{
			IDs:          []uuid.UUID{testUUID},
			ExtIDs:       []string{"testExtID"},
			Targets:      []string{"testTarget"},
			Statuses:     []entity.VerificationStatus{entity.VerificationStatusPending},
			ProviderType: &providerType,
		},
		Pagination: &dto.Pagination{
			Limit:  10,
			Offset: 0,
		},
	}

	cols := []string{
		"id",
		"user_ext_id",
		"provider_type",
		"target",
		"secret",
		"status",
		"expires_at",
		"verified_at",
		"created_at",
		"updated_at",
	}

	tests := []struct {
		name string
		args args
		want func(a args, f fields) ([]*entity.Verification, int, error)
	}{
		{
			name: "nil filters",
			args: args{
				ctx:     testCtx,
				filters: nil,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				return nil, 0, fmt.Errorf("verificationsSource.Filter: %w", shared.ErrEmptyInput)
			},
		},
		{
			name: "nil filters.Filters",
			args: args{
				ctx:     testCtx,
				filters: &dto.FilterVerifications{},
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				return nil, 0, fmt.Errorf("verificationsSource.Filter: %w", shared.ErrEmptyInput)
			},
		},
		{
			name: "failed to begin transaction",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				f.db.ExpectBegin().WillReturnError(testErr)

				return nil, 0, fmt.Errorf("verificationsSource.Filter: begin tx: %w", testErr)
			},
		},
		{
			name: "failed to count query",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return nil, 0, fmt.Errorf("verificationsSource.Filter: count query: %w", testErr)
			},
		},
		{
			name: "correct with empty result",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
				f.db.ExpectCommit()

				return nil, 0, nil
			},
		},
		{
			name: "failed to commit on empty result",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
				f.db.ExpectCommit().WillReturnError(testErr)

				f.logger.EXPECT().Error(
					"verificationsSource.Filter: failed to rollback transaction",
					gomock.Any(),
				)

				return nil, 0, fmt.Errorf("verificationsSource.Filter: commit: %w", testErr)
			},
		},
		{
			name: "failed to query",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				f.db.ExpectQuery("select (.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
						a.filters.Pagination.Limit,
						0,
					).
					WillReturnError(testErr)
				f.db.ExpectRollback()

				return nil, 0, fmt.Errorf("verificationsSource.Filter: query: %w", testErr)
			},
		},
		{
			name: "failed to scan row",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				r := sqlmock.NewRows(cols).AddRow(
					"invalid-uuid",
					"testUserExtID",
					1,
					"testTarget",
					"testSecret",
					1,
					testTime,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				f.db.ExpectQuery("select (.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
						a.filters.Pagination.Limit,
						0,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return nil, 0, fmt.Errorf("verificationsSource.Filter: scan: %w", errors.New(`sql: Scan error on column index 0, name "id": Scan: invalid UUID length: 12`))
			},
		},
		{
			name: "rows error",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					"testSecret",
					1,
					testTime,
					nil,
					testTime,
					nil,
				).RowError(0, testErr)

				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				f.db.ExpectQuery("select (.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
						a.filters.Pagination.Limit,
						0,
					).
					WillReturnRows(r)
				f.db.ExpectRollback()

				return nil, 0, fmt.Errorf("verificationsSource.Filter: rows error: %w", testErr)
			},
		},
		{
			name: "failed to commit transaction",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					"testSecret",
					1,
					testTime,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				f.db.ExpectQuery("select (.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
						a.filters.Pagination.Limit,
						0,
					).
					WillReturnRows(r)
				f.db.ExpectCommit().WillReturnError(testErr)

				return nil, 0, fmt.Errorf("verificationsSource.Filter: commit: %w", testErr)
			},
		},
		{
			name: "correct",
			args: args{
				ctx:     testCtx,
				filters: testFilters,
			},
			want: func(a args, f fields) ([]*entity.Verification, int, error) {
				r := sqlmock.NewRows(cols).AddRow(
					testUUID,
					"testUserExtID",
					1,
					"testTarget",
					"testSecret",
					1,
					testTime,
					nil,
					testTime,
					nil,
				)

				f.db.ExpectBegin()
				f.db.ExpectQuery("select count(.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
					).
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
				f.db.ExpectQuery("select (.*)").
					WithArgs(
						pq.Array(a.filters.Filters.IDs),
						pq.Array(a.filters.Filters.ExtIDs),
						pq.Array(a.filters.Filters.Targets),
						pq.Array(a.filters.Filters.Statuses),
						a.filters.Filters.ProviderType,
						a.filters.Pagination.Limit,
						0,
					).
					WillReturnRows(r)
				f.db.ExpectCommit()

				return []*entity.Verification{
					{
						ID:           testUUID,
						UserExtID:    "testUserExtID",
						ProviderType: 1,
						Target:       "testTarget",
						Secret:       "testSecret",
						Status:       1,
						ExpiresAt:    testTime,
						VerifiedAt:   nil,
						CreatedAt:    testTime,
						UpdatedAt:    nil,
					},
				}, 1, nil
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

			source := NewVerificationsSource(sqlx.NewDb(db, "sqlmock"), f.logger)

			expected, expectedTotal, expectedErr := tt.want(tt.args, f)
			actual, actualTotal, actualErr := source.Filter(tt.args.ctx, tt.args.filters)

			if expectedErr != nil {
				assert.EqualError(t, actualErr, expectedErr.Error())
				assert.Nil(t, actual)
				assert.Zero(t, actualTotal)
			} else {
				assert.Equal(t, expected, actual)
				assert.Equal(t, expectedTotal, actualTotal)
				assert.NoError(t, actualErr)
			}
		})
	}
}
