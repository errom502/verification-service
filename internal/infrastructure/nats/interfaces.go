package nats

import (
	"context"
	"verification-service/internal/entity"
)

type VerificationHandler interface {
	HandleDeliveryFailedEvent(ctx context.Context, event *entity.VerificationDeliveryFailedEvent) entity.HandleResult
}
