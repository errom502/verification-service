package entity

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

// Внутренние события

type VerificationCreatedEvent struct {
	EventID        uuid.UUID `json:"event_id"`
	VerificationID uuid.UUID `json:"verification_id"`
	UserExtID      string    `json:"user_ext_id"`
	ProviderType   string    `json:"provider_type"`
	TargetValue    string    `json:"target_value"`
	Secret         string    `json:"secret"`
	ExpiresAt      time.Time `json:"expires_at"`
}

type VerificationDeliveryFailedEvent struct {
	EventID        uuid.UUID `json:"event_id"`
	VerificationID uuid.UUID `json:"verification_id"`
	Reason         string    `json:"reason"`
}

func (v *VerificationDeliveryFailedEvent) Validate() error {
	if v == nil {
		return nil
	}

	if v.EventID == uuid.Nil {
		return errors.New("VerificationDeliveryFailedEvent.Validate: eventID is nil")
	}

	if v.VerificationID == uuid.Nil {
		return errors.New("VerificationDeliveryFailedEvent.Validate: verificaionID is nil")
	}

	if v.Reason == "" {
		return errors.New("VerificationDeliveryFailedEvent.Validate: reason is empty")

	}

	return nil
}

// Внешние события

type VerificationVerifiedEvent struct {
	EventID        uuid.UUID `json:"event_id"`
	VerificationID uuid.UUID `json:"verification_id"`
	UserExtID      string    `json:"user_ext_id"`
	ProviderType   string    `json:"provider_type"`
	TargetValue    string    `json:"target_value"`
	VerifiedAt     time.Time `json:"verified_at"`
}

type VerificationFailedEvent struct {
	EventID        uuid.UUID `json:"event_id"`
	VerificationID uuid.UUID `json:"verification_id"`
	UserExtID      string    `json:"user_ext_id"`
	ProviderType   string    `json:"provider_type"`
	TargetValue    string    `json:"target_value"`
	Reason         string    `json:"reason"`
}

type VerificationExpiredEvent struct {
	EventID        uuid.UUID `json:"event_id"`
	VerificationID uuid.UUID `json:"verification_id"`
	UserExtID      string    `json:"user_ext_id"`
	ProviderType   string    `json:"provider_type"`
	TargetValue    string    `json:"target_value"`
	ExpiredAt      time.Time `json:"expired_at"`
}
