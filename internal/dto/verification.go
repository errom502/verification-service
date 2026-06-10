package dto

import (
	"time"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type NewVerification struct {
	UserExtID    string
	ProviderType entity.ProviderType
	Target       string
	Secret       string
	ExpiresAt    time.Time
}

type RetryVerification struct {
	ID        uuid.UUID
	Secret    string
	ExpiresAt time.Time
}

type VerifyVerification struct {
	ID         uuid.UUID
	HashSecret string
}

type FilterVerifications struct {
	Filters    *Filters
	Pagination *Pagination
}

type Filters struct {
	IDs          []uuid.UUID
	ExtIDs       []string
	Targets      []string
	Statuses     []entity.VerificationStatus
	ProviderType *entity.ProviderType
}

type Pagination struct {
	Limit  int
	Offset int
}
