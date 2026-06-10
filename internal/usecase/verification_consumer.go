package usecase

import (
	"context"
	"errors"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/source/pgsql"
	"github.com/errom502/verification-service/internal/tools"

	"go.uber.org/zap"
)

type verificationConsumer struct {
	cacheRepository         CacheRepository
	verificationsRepository VerificationRepository
	logger                  tools.Logger
}

func NewVerificationConsumer(
	cacheRepository CacheRepository,
	verificationsRepository VerificationRepository,
	logger tools.Logger,
) *verificationConsumer {
	return &verificationConsumer{
		cacheRepository:         cacheRepository,
		verificationsRepository: verificationsRepository,
		logger:                  logger,
	}
}

func (v *verificationConsumer) HandleDeliveryFailedEvent(ctx context.Context, event *entity.VerificationDeliveryFailedEvent) entity.HandleResult {
	if event == nil {
		v.logger.Error(
			"verificationUsecase.HandleDeliveryFailedEvent: empty event",
		)
		return entity.ResultAck
	}

	if err := event.Validate(); err != nil {
		v.logger.Error(
			"verificationUsecase.HandleDeliveryFailedEvent: event validation error",
			zap.String("eventID", event.EventID.String()),
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return entity.ResultAck
	}

	locked, err := v.cacheRepository.LockEventByID(ctx, event.EventID)
	if err != nil {
		v.logger.Error(
			"verificationUsecase.HandleDeliveryFailedEvent: failed to lock event",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return entity.ResultRetry
	}

	// Если ключ уже создан, то событие нужно завершить
	if !locked {
		return entity.ResultAck
	}

	if err := v.verificationsRepository.UpdateToFailedVerification(ctx, event.VerificationID, event.Reason); err != nil {
		switch {
		case errors.Is(err, pgsql.ErrRowsNotAffected):
			return entity.ResultAck
		default:
			v.logger.Error(
				"verificationUsecase.HandleDeliveryFailedEvent: failed to update to failed verification",
				zap.String("verificationID", event.VerificationID.String()),
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			if cacheErr := v.cacheRepository.DeleteEventByID(ctx, event.EventID); cacheErr != nil {
				v.logger.Error(
					"verificationUsecase.HandleDeliveryFailedEvent: failed to delete key from redis",
					zap.String("eventID", event.EventID.String()),
					zap.Error(cacheErr),
				)
			}
			return entity.ResultRetry
		}
	}

	return entity.ResultAck
}
