package entity

import (
	"strings"
	"time"

	"github.com/google/uuid"
)

type EventStatus int

const (
	EventStatusInvalid EventStatus = iota
	EventStatusPending
	EventStatusSent
	EventStatusFailed
)

type EventType int

const (
	EventInvalidVerificationType EventType = iota
	EventTypeVerificationCreated
	EventTypeVerificationVerified
	EventTypeVerificationFailed
	EventTypeVerificationExpired
)

// OutboxEvent — универсальная структура события из outbox_verifications.
//
// Возможные значения EventType:
//   - "verification.<provider_type>.created"  (например "verification.email.created")
//   - "verification.verified"
//   - "verification.failed"
//   - "verification.expired"
type OutboxEvent struct {
	ID          uuid.UUID
	EventType   string
	Payload     map[string]any
	Status      EventStatus
	Attempts    int
	NextRetryAt *time.Time
	SentAt      *time.Time
	CreatedAt   time.Time
	UpdatedAt   *time.Time
}

// Определяет тип события
func (o *OutboxEvent) GetEventType() EventType {
	switch o.EventType {
	case "verification.verified":
		return EventTypeVerificationVerified

	case "verification.failed":
		return EventTypeVerificationFailed

	case "verification.expired":
		return EventTypeVerificationExpired
	}

	parts := strings.Split(o.EventType, ".")

	if len(parts) != 3 {
		return EventInvalidVerificationType
	}

	if parts[0] != "verification" || parts[2] != "created" {
		return EventInvalidVerificationType
	}

	if providerTypeFromString(parts[1]) == ProviderTypeInvalid {
		return EventInvalidVerificationType
	}

	return EventTypeVerificationCreated
}
