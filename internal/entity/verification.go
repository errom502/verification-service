package entity

import (
	"time"

	"github.com/google/uuid"
)

const (
	VerificationStatusInvalid VerificationStatus = iota
	VerificationStatusPending
	VerificationStatusVerified
	VerificationStatusFailed
	VerificationStatusExpired
)

type VerificationStatus int

func (v VerificationStatus) String() string {
	switch v {
	case VerificationStatusPending:
		return "pending"
	case VerificationStatusVerified:
		return "verified"
	case VerificationStatusFailed:
		return "failed"
	case VerificationStatusExpired:
		return "expired"
	default:
		return "invalid"
	}
}

type Verification struct {
	ID           uuid.UUID
	UserExtID    string
	ProviderType ProviderType
	Target       string
	Secret       string
	Status       VerificationStatus
	UpdatedAt    *time.Time
	ExpiresAt    time.Time
	VerifiedAt   *time.Time
	CreatedAt    time.Time
}

func (v *Verification) GetUpdatedAt() *time.Time {
	if v == nil {
		return nil
	}

	return v.UpdatedAt
}

func (v *Verification) GetVerifiedAt() *time.Time {
	if v == nil {
		return nil
	}

	return v.UpdatedAt
}
