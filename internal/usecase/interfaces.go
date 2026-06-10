package usecase

import (
	"context"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type CacheRepository interface {
	DeleteEventByID(ctx context.Context, eventID uuid.UUID) error
	IncrementVerifyAttemptKey(ctx context.Context, verificationID uuid.UUID) (int, error)
	IncrementCreateKey(ctx context.Context, providerType entity.ProviderType, value string, limit int) (int, error)
	LockEventByID(ctx context.Context, eventID uuid.UUID) (bool, error)
	DeleteCreateKey(ctx context.Context, providerType entity.ProviderType, value string) error
	DeleteVerifyAttemptKey(ctx context.Context, providerType entity.ProviderType, value string) error
}

type VerificationRepository interface {
	Create(ctx context.Context, verification *dto.NewVerification, eventType string) (uuid.UUID, error)
	DeleteOldVerifications(ctx context.Context, limit int, interval time.Duration) error
	GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error)
	UpdateToExpiredVerifications(ctx context.Context, limit int) error
	UpdateToFailedVerification(ctx context.Context, id uuid.UUID, reason string) error
	UpdateToVerifiedVerification(ctx context.Context, id uuid.UUID) error
	UpdateToPendingVerification(ctx context.Context, verificationUpdate *dto.RetryVerification, eventType string) error
	Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error)
}

type OutboxVerificationsRepository interface {
	DeleteCompletedOutboxEvents(ctx context.Context, limit int, interval time.Duration) error
	GetPendingEvents(ctx context.Context, limit int, attemptLimit int) ([]*entity.OutboxEvent, error)
	UpdateEventAttempt(ctx context.Context, eventID uuid.UUID, nextRetryAt time.Duration, attemptLimit int) error
	UpdateToSentEvent(ctx context.Context, eventID uuid.UUID) error
	DeleteEventsByIDs(ctx context.Context, ids []uuid.UUID) error
	UpdateToFailedEvent(ctx context.Context, eventID uuid.UUID) error
}

type VerificationProducer interface {
	PublishVerificationCreated(ctx context.Context, event *entity.VerificationCreatedEvent) error
	PublishVerificationExpired(ctx context.Context, event *entity.VerificationExpiredEvent) error
	PublishVerificationFailed(ctx context.Context, event *entity.VerificationFailedEvent) error
	PublishVerificationVerified(ctx context.Context, event *entity.VerificationVerifiedEvent) error
}

type SecretBuilder interface {
	GenerateSecret(providerType entity.ProviderType) (string, error)
}

type HashTool interface {
	BuildVerificationHash(verificationID uuid.UUID, secret string) string
}
