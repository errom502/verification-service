package nats

import (
	"context"

	"github.com/errom502/verification-service/internal/entity"
)

type VerificationHandler interface {
	HandleDeliveryFailedEvent(ctx context.Context, event *entity.VerificationDeliveryFailedEvent) entity.HandleResult
}
