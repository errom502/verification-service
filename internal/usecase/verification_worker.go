package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/source/pgsql"
	"github.com/errom502/verification-service/internal/tools"

	"go.uber.org/zap"
)

type verificationWorkerUsecase struct {
	verificationsRepository       VerificationRepository
	outboxVerificationsRepository OutboxVerificationsRepository
	producer                      VerificationProducer
	EventsLimit                   int
	AttemptLimit                  int
	NextRetryAtInterval           time.Duration
	logger                        tools.Logger
}

func NewVerificationWorkerUsecase(
	verificationsRepository VerificationRepository,
	outboxVerificationsRepository OutboxVerificationsRepository,
	producer VerificationProducer,
	EventsLimit int,
	AttemptLimit int,
	NextRetryAtInterval time.Duration,
	logger tools.Logger,
) *verificationWorkerUsecase {
	return &verificationWorkerUsecase{
		verificationsRepository:       verificationsRepository,
		outboxVerificationsRepository: outboxVerificationsRepository,
		producer:                      producer,
		EventsLimit:                   EventsLimit,
		AttemptLimit:                  AttemptLimit,
		NextRetryAtInterval:           NextRetryAtInterval,
		logger:                        logger,
	}
}

// ProcessOutbox получает набор pending-событий из outbox и публикует каждое в NATS.
// Прерывает обработку набора событий только при фатальных ошибках БД.
// Ошибки отдельных событий (невалидный payload, ErrLockExpired) не прерывают батч.
func (v *verificationWorkerUsecase) ProcessOutbox(ctx context.Context) error {
	events, err := v.outboxVerificationsRepository.GetPendingEvents(ctx, v.EventsLimit, v.AttemptLimit)
	if err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.ProcessOutbox: can't get pending events",
			zap.Error(err),
		)
		return fmt.Errorf("verificationWorkerUsecase.ProcessOutbox: %w", err)
	}

	if len(events) == 0 {
		return nil
	}

	for _, event := range events {
		if event == nil {
			continue
		}
		if err := v.publishEvent(ctx, event); err != nil {
			return fmt.Errorf("verificationWorkerUsecase.ProcessOutbox: %w", err)
		}
	}

	return nil
}

// publishEvent - маршрутизирует событие до соответствующего метода
// вернет ошибку при некорректном типе события либо при ошибке с бд.
func (v *verificationWorkerUsecase) publishEvent(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	switch eventOutbox.GetEventType() {
	case entity.EventTypeVerificationCreated:
		return v.publishVerificationCreated(ctx, eventOutbox)
	case entity.EventTypeVerificationVerified:
		return v.publishVerificationVerified(ctx, eventOutbox)
	case entity.EventTypeVerificationFailed:
		return v.publishVerificationFailed(ctx, eventOutbox)
	case entity.EventTypeVerificationExpired:
		return v.publishVerificationExpired(ctx, eventOutbox)
	default:
		v.logger.Error(
			"verificationWorkerUsecase.ProcessOutbox: invalid event type",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.String("event type", eventOutbox.EventType),
		)
		return ErrInvalidEventType
	}
}

// publishVerificationCreated обрабатывает и отправляет событие созданной верификации
// если ивент невалидный - помечает в outbox как failed, отправка не производится, возвращает nil,
// при неуспешной отправке инкрементирует попытку отправки, вернет nil
// при успешной отправке - помечает в outbox как sent, вернет nil
// при неудачном выполнении кейсов, описанных выше вернет ошибку
func (v *verificationWorkerUsecase) publishVerificationCreated(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	event := &entity.VerificationCreatedEvent{}
	if err := event.FromOutboxEvent(eventOutbox); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationCreated: invalid event data",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.updateToFailed(ctx, eventOutbox)
	}

	if err := v.producer.PublishVerificationCreated(ctx, event); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationCreated: failed to publish",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.incrementAttempt(ctx, eventOutbox)
	}

	return v.updateToSent(ctx, eventOutbox)
}

// publishVerificationVerified обрабатывает и отправляет событие успешной верификации
// если ивент невалидный - помечает в outbox как failed, отправка не производится, возвращает nil,
// при неуспешной отправке инкрементирует попытку отправки, вернет nil
// при успешной отправке - помечает в outbox как sent, вернет nil
// при неудачном выполнении кейсов, описанных выше вернет ошибку
func (v *verificationWorkerUsecase) publishVerificationVerified(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	event := &entity.VerificationVerifiedEvent{}
	if err := event.FromOutboxEvent(eventOutbox); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationVerified: invalid event data",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.updateToFailed(ctx, eventOutbox)
	}

	if err := v.producer.PublishVerificationVerified(ctx, event); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationVerified: failed to publish",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.incrementAttempt(ctx, eventOutbox)
	}

	return v.updateToSent(ctx, eventOutbox)
}

// publishVerificationExpired обрабатывает и отправляет событие истекшей верификации
// если ивент невалидный - помечает в outbox как failed, отправка не производится, возвращает nil,
// при неуспешной отправке инкрементирует попытку отправки, вернет nil
// при успешной отправке - помечает в outbox как sent, вернет nil
// при неудачном выполнении кейсов, описанных выше вернет ошибку
func (v *verificationWorkerUsecase) publishVerificationExpired(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	event := &entity.VerificationExpiredEvent{}
	if err := event.FromOutboxEvent(eventOutbox); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationExpired: invalid event data",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.updateToFailed(ctx, eventOutbox)
	}

	if err := v.producer.PublishVerificationExpired(ctx, event); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationExpired: failed to publish",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.incrementAttempt(ctx, eventOutbox)
	}

	return v.updateToSent(ctx, eventOutbox)
}

// publishVerificationFailed обрабатывает и отправляет событие неудачной верификации
// если ивент невалидный - помечает в outbox как failed, отправка не производится, возвращает nil,
// при неуспешной отправке инкрементирует попытку отправки, вернет nil
// при успешной отправке - помечает в outbox как sent, вернет nil
// при неудачном выполнении кейсов, описанных выше вернет ошибку
func (v *verificationWorkerUsecase) publishVerificationFailed(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	event := &entity.VerificationFailedEvent{}
	if err := event.FromOutboxEvent(eventOutbox); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationFailed: invalid event data",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.updateToFailed(ctx, eventOutbox)
	}

	if err := v.producer.PublishVerificationFailed(ctx, event); err != nil {
		v.logger.Error(
			"verificationWorkerUsecase.publishVerificationFailed: failed to publish",
			zap.String("eventID", eventOutbox.ID.String()),
			zap.Error(err),
		)
		return v.incrementAttempt(ctx, eventOutbox)
	}

	return v.updateToSent(ctx, eventOutbox)
}

// updateToSent помечает outbox-запись как успешно отправленную.
//
// при истечении блокировки текущим воркером вернется nil,
// если ошибка бд - вернет ошибку.
func (v *verificationWorkerUsecase) updateToSent(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	if err := v.outboxVerificationsRepository.UpdateToSentEvent(ctx, eventOutbox.ID); err != nil {
		switch {
		case errors.Is(err, pgsql.ErrLockExpired):
			v.logger.Warn(
				"verificationWorkerUsecase.updateToSent: can't update to sent event",
				zap.String("eventID", eventOutbox.ID.String()),
				zap.String("event type", eventOutbox.EventType),
				zap.Error(err),
			)
		default:
			v.logger.Error(
				"verificationWorkerUsecase.updateToSent: can't update to sent event",
				zap.String("eventID", eventOutbox.ID.String()),
				zap.String("event type", eventOutbox.EventType),
				zap.Error(err),
			)
			return fmt.Errorf("verificationWorkerUsecase.updateToSent: can't update to sent event: %w", err)
		}
	}
	return nil
}

// incrementAttempt инкрементирует счётчик попыток отправки события и выставляет next_retry_at.
//
// при превышении лимита выставляет статус failed
// при истечении блокировки текущим воркером вернется nil,
// если ошибка бд - вернет ошибку.
func (v *verificationWorkerUsecase) incrementAttempt(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	if errUpdate := v.outboxVerificationsRepository.UpdateEventAttempt(ctx, eventOutbox.ID, v.NextRetryAtInterval, v.AttemptLimit); errUpdate != nil {
		switch {
		case errors.Is(errUpdate, pgsql.ErrLockExpired):
			v.logger.Warn(
				"verificationWorkerUsecase.incrementAttempt: can't update to attempt event",
				zap.String("eventID", eventOutbox.ID.String()),
				zap.String("event type", eventOutbox.EventType),
				zap.Error(errUpdate),
			)
		default:
			v.logger.Error(
				"verificationWorkerUsecase.incrementAttempt: can't update to attempt event",
				zap.String("eventID", eventOutbox.ID.String()),
				zap.String("event type", eventOutbox.EventType),
				zap.Error(errUpdate),
			)
			return fmt.Errorf("verificationWorkerUsecase.incrementAttempt: can't update attempt event: %w", errUpdate)
		}
	}
	return nil
}

// updateToFailed обновляет записи статус на failed.
//
// при истечении блокировки текущим воркером вернется nil,
// если ошибка бд - вернет ошибку.
func (v *verificationWorkerUsecase) updateToFailed(ctx context.Context, eventOutbox *entity.OutboxEvent) error {
	if errUpdate := v.outboxVerificationsRepository.UpdateToFailedEvent(ctx, eventOutbox.ID); errUpdate != nil {
		switch {
		case errors.Is(errUpdate, pgsql.ErrLockExpired):
			v.logger.Warn(
				"verificationWorkerUsecase.publishEvent: can't update to failed event",
				zap.Error(errUpdate),
			)
		default:
			v.logger.Error(
				"verificationWorkerUsecase.publishEvent:  can't update to failed event",
				zap.String("eventID", eventOutbox.ID.String()),
				zap.Error(errUpdate),
			)
			return fmt.Errorf("verificationWorkerUsecase.publishEvent:  can't update to failed event: %w", errUpdate)
		}
	}
	return nil
}
