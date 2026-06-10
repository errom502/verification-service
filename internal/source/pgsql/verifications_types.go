package pgsql

import (
	"time"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type verificationRow struct {
	ID           uuid.UUID  `db:"id"`
	UserExtID    string     `db:"user_ext_id"`
	ProviderType int        `db:"provider_type"`
	Target       string     `db:"target"`
	Secret       string     `db:"secret"`
	Status       int        `db:"status"`
	ExpiresAt    time.Time  `db:"expires_at"`
	VerifiedAt   *time.Time `db:"verified_at"`
	CreatedAt    time.Time  `db:"created_at"`
	UpdatedAt    *time.Time `db:"updated_at"`
}

type verificationsRow []*verificationRow

func providerTypeToString(provider entity.ProviderType) string {
	return provider.String()
}

func (v *verificationRow) toEntity() *entity.Verification {
	if v == nil {
		return nil
	}

	return &entity.Verification{
		ID:           v.ID,
		UserExtID:    v.UserExtID,
		ProviderType: entity.ProviderType(v.ProviderType),
		Target:       v.Target,
		Secret:       v.Secret,
		Status:       entity.VerificationStatus(v.Status),
		UpdatedAt:    v.UpdatedAt,
		ExpiresAt:    v.ExpiresAt,
		VerifiedAt:   v.VerifiedAt,
		CreatedAt:    v.CreatedAt,
	}
}
