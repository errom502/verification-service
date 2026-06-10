package dto

import (
	"fmt"
	"net/mail"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"
)

func (v *FilterVerifications) Validate() error {
	if v == nil {
		return nil
	}

	if v.Filters == nil {
		return fmt.Errorf("FilterVerifications.Validate: %w", shared.ErrEmptyInput)
	}

	if v.Filters.ProviderType != nil && *v.Filters.ProviderType == entity.ProviderTypeInvalid {
		return fmt.Errorf("FilterVerifications.Validate: %w", shared.ErrInvalidProviderType)
	}

	if len(v.Filters.Statuses) > 0 {
		for _, status := range v.Filters.Statuses {
			if status == entity.VerificationStatusInvalid {
				return fmt.Errorf("FilterVerifications.Validate: invalid verification status: %s, error: %w", status.String(), shared.ErrInvalidInput)
			}
		}
	}

	if v.Pagination != nil {
		if err := v.Pagination.validate(); err != nil {
			return fmt.Errorf("FilterVerifications.Validate: %w", err)
		}
	}

	return nil
}

func (p *Pagination) validate() error {
	if p == nil {
		return nil
	}

	if p.Limit < 0 {
		return fmt.Errorf("Pagination.validate: limit is lower zero: %w", shared.ErrInvalidInput)
	}

	if p.Offset < 0 {
		return fmt.Errorf("Pagination.validate: offset is lower zero: %w", shared.ErrInvalidInput)
	}

	return nil
}

func (v *NewVerification) Validate() error {
	if v == nil {
		return nil
	}

	if v.UserExtID == "" {
		return fmt.Errorf("NewVerification.Validate: empty ext id: %w", shared.ErrInvalidInput)
	}

	if v.ProviderType == entity.ProviderTypeInvalid {
		return fmt.Errorf("NewVerification.Validate:  invalid provider type: %s : %w", v.ProviderType.String(), shared.ErrInvalidInput)
	}

	if v.Target == "" {
		return fmt.Errorf("NewVerification.Validate:  empty target: %w", shared.ErrInvalidInput)
	}

	if err := v.validateTarget(); err != nil {
		return fmt.Errorf("NewVerification.Validate:  invalid target: %w", err)
	}

	return nil
}

func (v *NewVerification) validateTarget() error {
	if v == nil {
		return nil
	}

	switch v.ProviderType {
	case entity.ProviderTypeEmail:
		if err := validateEmail(v.Target); err != nil {
			return fmt.Errorf("NewVerification.validateTarget: %w", err)
		}
	default:
		return fmt.Errorf("NewVerification.validateTarget: unsupported provider type: %s: %w", v.ProviderType.String(), shared.ErrInvalidInput)
	}

	return nil
}

func validateEmail(email string) error {
	const maxEmailLength = 254

	if len(email) > maxEmailLength {
		return fmt.Errorf("validateEmail: email exceeds max length (%d): %w", maxEmailLength, shared.ErrInvalidInput)
	}

	if _, err := mail.ParseAddress(email); err != nil {
		return fmt.Errorf("validateEmail: invalid email format: %w", shared.ErrInvalidInput)
	}

	return nil
}
