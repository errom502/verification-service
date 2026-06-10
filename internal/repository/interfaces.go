package repository

import (
	"context"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type CacheSource interface {
	DeleteEventByID(ctx context.Context, eventID uuid.UUID) error
	IncrementVerifyAttemptKey(ctx context.Context, verificationID uuid.UUID) (int, error)
	IncrementCreateKey(ctx context.Context, providerType entity.ProviderType, value string, limit int) (int, error)
	LockEventByID(ctx context.Context, eventID uuid.UUID) (bool, error)
	DeleteCreateKey(ctx context.Context, providerType entity.ProviderType, value string) error
	DeleteVerifyAttemptKey(ctx context.Context, providerType entity.ProviderType, value string) error
}

type VerificationSource interface {
	Create(ctx context.Context, verification *dto.NewVerification, eventType string) (uuid.UUID, error)
	DeleteOldVerifications(ctx context.Context, limit int, interval time.Duration) error
	GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error)
	UpdateToExpiredVerifications(ctx context.Context, limit int) error
	UpdateToFailedVerification(ctx context.Context, id uuid.UUID, reason string) error
	UpdateToVerifiedVerification(ctx context.Context, id uuid.UUID) error
	UpdateToPendingVerification(ctx context.Context, verificationUpdate *dto.RetryVerification, eventType string) error
	Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error)
}

type OutboxVerificationsSource interface {
	DeleteCompletedOutboxEvents(ctx context.Context, limit int, interval time.Duration) error
	GetPendingEvents(ctx context.Context, limit int, attemptLimit int) ([]*entity.OutboxEvent, error)
	UpdateEventAttempt(ctx context.Context, eventID uuid.UUID, nextRetryAt time.Duration, attemptLimit int) error
	UpdateToSentEvent(ctx context.Context, eventID uuid.UUID) error
	DeleteEventsByIDs(ctx context.Context, ids []uuid.UUID) error
	UpdateToFailedEvent(ctx context.Context, eventID uuid.UUID) error
}
