package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type outboxVerificationRepository struct {
	source OutboxVerificationsSource
}

func NewOutboxVerificationRepository(source OutboxVerificationsSource) *outboxVerificationRepository {
	return &outboxVerificationRepository{
		source: source,
	}
}

func (o *outboxVerificationRepository) DeleteCompletedOutboxEvents(ctx context.Context, limit int, interval time.Duration) error {
	if err := o.source.DeleteCompletedOutboxEvents(ctx, limit, interval); err != nil {
		return fmt.Errorf("outboxVerificationRepository.DeleteCompletedOutboxEvents: %w", err)
	}
	return nil
}

func (o *outboxVerificationRepository) GetPendingEvents(ctx context.Context, limit int, attemptLimit int) ([]*entity.OutboxEvent, error) {
	events, err := o.source.GetPendingEvents(ctx, limit, attemptLimit)
	if err != nil {
		return nil, fmt.Errorf("outboxVerificationRepository.GetPendingEvents: %w", err)
	}
	return events, nil
}

func (o *outboxVerificationRepository) UpdateEventAttempt(ctx context.Context, eventID uuid.UUID, nextRetryAt time.Duration, attemptLimit int) error {
	if err := o.source.UpdateEventAttempt(ctx, eventID, nextRetryAt, attemptLimit); err != nil {
		return fmt.Errorf("outboxVerificationRepository.UpdateEventAttempt: %w", err)
	}
	return nil
}

func (o *outboxVerificationRepository) UpdateToSentEvent(ctx context.Context, eventID uuid.UUID) error {
	if err := o.source.UpdateToSentEvent(ctx, eventID); err != nil {
		return fmt.Errorf("outboxVerificationRepository.UpdateToSentEvent: %w", err)
	}
	return nil
}

func (o *outboxVerificationRepository) DeleteEventsByIDs(ctx context.Context, ids []uuid.UUID) error {
	if err := o.source.DeleteEventsByIDs(ctx, ids); err != nil {
		return fmt.Errorf("outboxVerificationRepository.DeleteEventsByIDs: %w", err)
	}
	return nil
}

func (o *outboxVerificationRepository) UpdateToFailedEvent(ctx context.Context, eventID uuid.UUID) error {
	if err := o.source.UpdateToFailedEvent(ctx, eventID); err != nil {
		return fmt.Errorf("outboxVerificationRepository.UpdateToFailedEvent: %w", err)
	}
	return nil
}
