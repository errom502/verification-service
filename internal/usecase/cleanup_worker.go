package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/tools"

	"go.uber.org/zap"
)

type cleanupWorker struct {
	verificationRepository       VerificationRepository
	outboxVerificationRepository OutboxVerificationsRepository
	// verificationsLimit максимальное количество устаревших верификаций для удаления за один раз.
	verificationsLimit int
	// verificationsInterval интервал для определения устаревших верификаций.
	verificationsInterval time.Duration
	// verificationsToExpiredLimit максимальное количество верификаций для перевода в статус expired за один раз.
	verificationsToExpiredLimit int
	// outboxEventsLimit максимальное количество устаревших событий в outbox для удаления за один раз.
	outboxEventsLimit int
	// outboxEventsInterval интервал для определения устаревших событий в outbox.
	outboxEventsInterval time.Duration

	logger tools.Logger
}

func NewCleanupWorker(
	verificationRepository VerificationRepository,
	outboxVerificationRepository OutboxVerificationsRepository,
	verificationsLimit int,
	verificationsInterval time.Duration,
	verificationsToExpiredLimit int,
	outboxEventsLimit int,
	outboxEventsInterval time.Duration,
	logger tools.Logger,
) (*cleanupWorker, error) {
	if verificationsLimit < 1 {
		return nil, errors.New("NewCleanupWorker: verificationsLimit must be greater than 0")
	}
	if verificationsInterval <= 0 {
		return nil, errors.New("NewCleanupWorker: verificationsInterval must be greater than 0")
	}
	if verificationsToExpiredLimit < 1 {
		return nil, errors.New("NewCleanupWorker: verificationsToExpiredLimit must be greater than 0")
	}
	if outboxEventsLimit < 1 {
		return nil, errors.New("NewCleanupWorker: outboxEventsLimit must be greater than 0")
	}
	if outboxEventsInterval <= 0 {
		return nil, errors.New("NewCleanupWorker: outboxEventsInterval must be greater than 0")
	}
	return &cleanupWorker{
		verificationRepository:       verificationRepository,
		outboxVerificationRepository: outboxVerificationRepository,
		verificationsLimit:           verificationsLimit,
		verificationsInterval:        verificationsInterval,
		verificationsToExpiredLimit:  verificationsToExpiredLimit,
		outboxEventsLimit:            outboxEventsLimit,
		outboxEventsInterval:         outboxEventsInterval,
		logger:                       logger,
	}, nil
}

// ProcessExpiredVerifications обновляет статус верификаций на expired для тех, которые устарели.
func (c *cleanupWorker) ProcessExpiredVerifications(ctx context.Context) error {
	if err := c.verificationRepository.UpdateToExpiredVerifications(ctx, c.verificationsToExpiredLimit); err != nil {
		c.logger.Error(
			"cleanupWorker.ProcessExpiredVerifications: failed to update to expired verifications",
			zap.Error(err),
		)
		return fmt.Errorf("cleanupWorker.ProcessExpiredVerifications: %w", err)
	}

	return nil
}

func (c *cleanupWorker) DeleteOldVerifications(ctx context.Context) error {
	if err := c.verificationRepository.DeleteOldVerifications(ctx, c.verificationsLimit, c.verificationsInterval); err != nil {
		c.logger.Error(
			"cleanupWorker.DeleteOldVerifications: failed to delete old verifications",
			zap.Error(err),
		)
		return fmt.Errorf("cleanupWorker.DeleteOldVerifications: %w", err)
	}
	return nil
}

func (c *cleanupWorker) DeleteOldOutboxEvents(ctx context.Context) error {
	if err := c.outboxVerificationRepository.DeleteCompletedOutboxEvents(ctx, c.outboxEventsLimit, c.outboxEventsInterval); err != nil {
		c.logger.Error(
			"cleanupWorker.DeleteOldOutboxEvents: failed to delete old outbox events",
			zap.Error(err),
		)
		return fmt.Errorf("cleanupWorker.DeleteOldOutboxEvents: %w", err)
	}
	return nil
}
