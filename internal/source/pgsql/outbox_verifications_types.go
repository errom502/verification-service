package pgsql

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type outboxEventRaw struct {
	ID          uuid.UUID  `db:"id"`
	EventType   string     `db:"event_type"`
	Payload     []byte     `db:"payload"`
	Status      int        `db:"status"`
	Attempts    int        `db:"attempts"`
	NextRetryAt *time.Time `db:"next_retry_at"`
	SentAt      *time.Time `db:"sent_at"`
	CreatedAt   time.Time  `db:"created_at"`
	UpdatedAt   *time.Time `db:"updated_at"`
}

func (o *outboxEventRaw) toEntity() (*entity.OutboxEvent, error) {
	if o == nil {
		return nil, nil
	}

	var payload map[string]any
	if err := json.Unmarshal(o.Payload, &payload); err != nil {
		return nil, fmt.Errorf("outboxEventRaw.toEntity: unmarshal payload (id=%s): %w", o.ID, err)
	}

	return &entity.OutboxEvent{
		ID:          o.ID,
		EventType:   o.EventType,
		Payload:     payload,
		Status:      eventStatusToEntity(o.Status),
		Attempts:    o.Attempts,
		NextRetryAt: o.NextRetryAt,
		SentAt:      o.SentAt,
		CreatedAt:   o.CreatedAt,
		UpdatedAt:   o.UpdatedAt,
	}, nil
}

func eventStatusToEntity(eventStatus int) entity.EventStatus {
	switch eventStatus {
	case 1:
		return entity.EventStatusPending
	case 2:
		return entity.EventStatusSent
	case 3:
		return entity.EventStatusFailed
	default:
		return entity.EventStatusInvalid
	}
}

type outboxEventRaws []*outboxEventRaw

func (o outboxEventRaws) toEntities() ([]*entity.OutboxEvent, error) {
	if len(o) == 0 {
		return nil, nil
	}

	events := make([]*entity.OutboxEvent, 0, len(o))

	raw := o
	for _, v := range raw {
		event, err := v.toEntity()
		if err != nil {
			return nil, fmt.Errorf("outboxEventRaws.toEntities: %w", err)
		}
		if event != nil {
			events = append(events, event)
		}
	}

	return events, nil
}
