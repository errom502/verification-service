package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type verificationRepository struct {
	source VerificationSource
}

func NewVerificationRepository(source VerificationSource) *verificationRepository {
	return &verificationRepository{
		source: source,
	}
}

func (v *verificationRepository) Create(ctx context.Context, verification *dto.NewVerification, eventType string) (uuid.UUID, error) {
	id, err := v.source.Create(ctx, verification, eventType)
	if err != nil {
		return uuid.Nil, fmt.Errorf("verificationRepository.Create: %w", err)
	}
	return id, nil
}

func (v *verificationRepository) DeleteOldVerifications(ctx context.Context, limit int, interval time.Duration) error {
	if err := v.source.DeleteOldVerifications(ctx, limit, interval); err != nil {
		return fmt.Errorf("verificationRepository.DeleteOldVerifications: %w", err)
	}
	return nil
}

func (v *verificationRepository) GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error) {
	verification, err := v.source.GetByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("verificationRepository.GetByID: %w", err)
	}
	return verification, nil
}

func (v *verificationRepository) UpdateToExpiredVerifications(ctx context.Context, limit int) error {
	if err := v.source.UpdateToExpiredVerifications(ctx, limit); err != nil {
		return fmt.Errorf("verificationRepository.UpdateToExpiredVerifications: %w", err)
	}
	return nil
}

func (v *verificationRepository) UpdateToFailedVerification(ctx context.Context, id uuid.UUID, reason string) error {
	if err := v.source.UpdateToFailedVerification(ctx, id, reason); err != nil {
		return fmt.Errorf("verificationRepository.UpdateToFailedVerification: %w", err)
	}
	return nil
}

func (v *verificationRepository) UpdateToVerifiedVerification(ctx context.Context, id uuid.UUID) error {
	if err := v.source.UpdateToVerifiedVerification(ctx, id); err != nil {
		return fmt.Errorf("verificationRepository.UpdateToVerifiedVerification: %w", err)
	}
	return nil
}

func (v *verificationRepository) UpdateToPendingVerification(ctx context.Context, verificationUpdate *dto.RetryVerification, eventType string) error {
	if err := v.source.UpdateToPendingVerification(ctx, verificationUpdate, eventType); err != nil {
		return fmt.Errorf("verificationRepository.UpdateToPendingVerification: %w", err)
	}
	return nil
}

func (v *verificationRepository) Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error) {
	verifications, total, err := v.source.Filter(ctx, filters)
	if err != nil {
		return nil, 0, fmt.Errorf("verificationRepositor.Filter: %w", err)
	}

	return verifications, total, nil
}
