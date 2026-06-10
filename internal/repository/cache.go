package repository

import (
	"context"
	"fmt"

	"github.com/errom502/verification-service/internal/entity"

	"github.com/google/uuid"
)

type cacheRepository struct {
	source CacheSource
}

func NewCacheRepository(source CacheSource) *cacheRepository {
	return &cacheRepository{
		source: source,
	}
}

func (c *cacheRepository) DeleteEventByID(ctx context.Context, eventID uuid.UUID) error {
	if err := c.source.DeleteEventByID(ctx, eventID); err != nil {
		return fmt.Errorf("cacheRepository.DeleteEventByID: %w", err)
	}
	return nil
}

func (c *cacheRepository) IncrementVerifyAttemptKey(ctx context.Context, verificationID uuid.UUID) (int, error) {
	keyValue, err := c.source.IncrementVerifyAttemptKey(ctx, verificationID)
	if err != nil {
		return 0, fmt.Errorf("cacheRepository.IncrementVerifyAttemptKey: %w", err)
	}
	return keyValue, nil
}

func (c *cacheRepository) IncrementCreateKey(ctx context.Context, providerType entity.ProviderType, value string, limit int) (int, error) {
	keyValue, err := c.source.IncrementCreateKey(ctx, providerType, value, limit)
	if err != nil {
		return 0, fmt.Errorf("cacheRepository.IncrementCreateKey: %w", err)
	}
	return keyValue, nil
}

func (c *cacheRepository) LockEventByID(ctx context.Context, eventID uuid.UUID) (bool, error) {
	isLocked, err := c.source.LockEventByID(ctx, eventID)
	if err != nil {
		return false, fmt.Errorf("cacheRepository.LockEventByID: %w", err)
	}
	return isLocked, nil
}

func (c *cacheRepository) DeleteCreateKey(ctx context.Context, providerType entity.ProviderType, value string) error {
	if err := c.source.DeleteCreateKey(ctx, providerType, value); err != nil {
		return fmt.Errorf("cacheRepository.DeleteCreateKey: %w", err)
	}
	return nil
}

func (c *cacheRepository) DeleteVerifyAttemptKey(ctx context.Context, providerType entity.ProviderType, value string) error {
	if err := c.source.DeleteVerifyAttemptKey(ctx, providerType, value); err != nil {
		return fmt.Errorf("cacheRepository.DeleteVerifyAttemptKey: %w", err)
	}
	return nil
}
