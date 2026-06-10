package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"
	"github.com/errom502/verification-service/internal/source/pgsql"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type verificationUsecase struct {
	cacheRepository         CacheRepository
	verificationsRepository VerificationRepository
	secretBuilder           SecretBuilder
	hashTool                HashTool
	verificationTTL         time.Duration
	createAttemptLimit      int
	verifyAttemtpLimit      int
	logger                  tools.Logger
}

func NewVerificationUsecase(
	cacheRepository CacheRepository,
	verificationsRepository VerificationRepository,
	secretBuilder SecretBuilder,
	hashTool HashTool,
	verificationTTL time.Duration,
	createAttemptLimit int,
	verifyAttemtpLimit int,
	logger tools.Logger,
) *verificationUsecase {
	return &verificationUsecase{
		cacheRepository:         cacheRepository,
		verificationsRepository: verificationsRepository,
		secretBuilder:           secretBuilder,
		hashTool:                hashTool,
		verificationTTL:         verificationTTL,
		createAttemptLimit:      createAttemptLimit,
		verifyAttemtpLimit:      verifyAttemtpLimit,
		logger:                  logger,
	}
}

// Create создает новую верификацию для заданного провайдера и значения.
func (v *verificationUsecase) Create(ctx context.Context, newVerification *dto.NewVerification) (uuid.UUID, error) {
	if newVerification == nil {
		return uuid.Nil, fmt.Errorf("verificationUsecase.Create: %w", shared.ErrEmptyInput)
	}

	if err := newVerification.Validate(); err != nil {
		v.logger.Error(
			"verificationUsecase.Create: failed validate newVerificaion",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return uuid.Nil, fmt.Errorf("verificationUsecase.Create: %w", err)
	}

	createAttempt, err := v.cacheRepository.IncrementCreateKey(ctx, newVerification.ProviderType, newVerification.Target, v.createAttemptLimit)
	if err != nil {
		v.logger.Error(
			"verificationUsecase.Create: failed to increment key in redis",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return uuid.Nil, fmt.Errorf("verificationUsecase.Create: %w", err)

	}

	if createAttempt > v.createAttemptLimit {
		return uuid.Nil, fmt.Errorf("verification.Create: %w", ErrExceededCreateLimit)
	}

	secret, err := v.secretBuilder.GenerateSecret(newVerification.ProviderType)
	if err != nil {
		v.logger.Error(
			"verificationUsecase.Create: failed to generate secret",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return uuid.Nil, fmt.Errorf("verificationUsecase.Create: %w", err)
	}

	newVerification.Secret = secret
	newVerification.ExpiresAt = time.Now().Add(v.verificationTTL)

	id, err := v.verificationsRepository.Create(ctx, newVerification, fmt.Sprintf("verification.%s.created", newVerification.ProviderType.String()))
	if err != nil {
		v.logger.Error(
			"verificationUsecase.Create: failed to create verification",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return uuid.Nil, fmt.Errorf("verificationUsecase.Create: %w", err)
	}

	return id, nil
}

// GetByID возвращает верификацию по ее ID.
func (v *verificationUsecase) GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error) {
	verification, err := v.verificationsRepository.GetByID(ctx, id)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return nil, fmt.Errorf("verificationUsecase.GetByID: %w", err)
		default:
			v.logger.Error(
				"verificationUsecase.GetByID: can't get verification by id",
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			return nil, fmt.Errorf("verificationUsecase.GetByID: %w", err)
		}
	}

	return verification, nil
}

// Retry делает повторную верификацию по ID.
// Если верификация находится в статусах pending или verified, вернется ошибка.
func (v *verificationUsecase) Retry(ctx context.Context, retryVerification *dto.RetryVerification) error {
	if retryVerification == nil {
		return fmt.Errorf("verificationUsecase.Retry: %w", shared.ErrEmptyInput)
	}

	verification, err := v.verificationsRepository.GetByID(ctx, retryVerification.ID)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return fmt.Errorf("verificationUsecase.Retry: %w", err)
		default:
			v.logger.Error(
				"verificationUsecase.Retry: can't get verification by id",
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			return fmt.Errorf("verificationUsecase.Retry: %w", err)
		}
	}

	if verification.Status == entity.VerificationStatusVerified {
		return fmt.Errorf("verificationUsecase.Retry: %w", ErrVerificationIsAlreadyVerified)
	}

	if verification.Status == entity.VerificationStatusPending {
		return fmt.Errorf("verificationUsecase.Retry: %w", ErrVerificaionIsPending)
	}

	secret, err := v.secretBuilder.GenerateSecret(verification.ProviderType)
	if err != nil {
		v.logger.Error(
			"verificationUsecase.Retry: failed to generate secret",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
		return fmt.Errorf("verificationUsecase.Retry: %w", err)
	}

	retryVerification.ExpiresAt = time.Now().Add(v.verificationTTL)
	retryVerification.Secret = secret

	if err := v.verificationsRepository.UpdateToPendingVerification(
		ctx,
		retryVerification,
		fmt.Sprintf("verification.%s.created", verification.ProviderType.String()),
	); err != nil {
		switch {
		case errors.Is(err, pgsql.ErrVerificaionRetry):
			return fmt.Errorf("verificationUsecase.Retry: %w", err)
		default:
			v.logger.Error(
				"verificationUsecase.Retry: failed to retry verification",
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			return fmt.Errorf("verificationUsecase.Retry: %w", err)
		}
	}

	return nil
}

func (v *verificationUsecase) Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error) {
	if filters == nil {
		return nil, 0, fmt.Errorf("verificationUsecase.Filter: %w", shared.ErrEmptyInput)
	}

	if err := filters.Validate(); err != nil {
		return nil, 0, fmt.Errorf("verificationUsecase.Filter: %w", err)
	}

	verifications, total, err := v.verificationsRepository.Filter(ctx, filters)
	if err != nil {
		v.logger.Error(
			"verificationUsecase.Filter: failed to filter verifications",
			zap.Error(err),
			zap.Any("request_id", ctx.Value(entity.RequestID)),
		)
	}

	return verifications, total, nil
}

// Verify метод подтверждения верификации
func (v *verificationUsecase) Verify(ctx context.Context, verifyVerification *dto.VerifyVerification) error {
	if verifyVerification == nil {
		return fmt.Errorf("verificationUsecase.Verify: %w", shared.ErrEmptyInput)
	}

	if verifyVerification.ID == uuid.Nil {
		return fmt.Errorf("verificationUsecase.Verify: %w", shared.ErrEmptyInput)
	}

	if verifyVerification.HashSecret == "" {
		return fmt.Errorf("verificationUsecase.Verify: %w", shared.ErrEmptyInput)
	}

	// TODO: если добавляется провайдер с коротким secret, нужно использовать лок в кэше v.cacheRepository.IncrementVerifyAttemptKey()

	verification, err := v.verificationsRepository.GetByID(ctx, verifyVerification.ID)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return fmt.Errorf("verificationUsecase.Verify: %w", err)
		default:
			v.logger.Error("verificationUsecase.Verify: failed to get by id",
				zap.String("verificationID", verifyVerification.ID.String()),
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			return fmt.Errorf("verificationUsecase.Verify: %w", err)
		}
	}

	if verification.Status == entity.VerificationStatusVerified {
		return fmt.Errorf("verificationUsecase.Verify: %w", ErrVerificationIsAlreadyVerified)
	}

	if verification.Status == entity.VerificationStatusFailed {
		return fmt.Errorf("verificationUsecase.Verify: %w", ErrVerificationFailed)
	}

	if verification.Status == entity.VerificationStatusExpired {
		return fmt.Errorf("verificationUsecase.Verify: %w", ErrVerificationExpired)
	}

	if verification.ExpiresAt.Before(time.Now()) {
		return fmt.Errorf("verificationUsecase.Verify: %w", ErrVerificationExpired)
	}

	switch verification.ProviderType {
	case entity.ProviderTypeEmail:
		if !v.verifyEmail(verifyVerification, verification.Secret) {
			return fmt.Errorf("verificationUsecase.Verify: %w", ErrSecretNotMatch)
		}
	default:
		return fmt.Errorf("verificationUsecase.Verify: %w", shared.ErrInvalidProviderType)

	}

	if err := v.verificationsRepository.UpdateToVerifiedVerification(ctx, verifyVerification.ID); err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return fmt.Errorf("verificationUsecase.Verify: %w", err)
		default:
			v.logger.Error("verificationUsecase.Verify: failed to update to verified verification",
				zap.String("verificationID", verifyVerification.ID.String()),
				zap.Error(err),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
				zap.Any("request_id", ctx.Value(entity.RequestID)),
			)
			return fmt.Errorf("verificationUsecase.Verify: %w", err)
		}
	}

	return nil
}

// verifyEmail проверяет соответствие секрета из бд и запроса
func (v *verificationUsecase) verifyEmail(verifyVerification *dto.VerifyVerification, secret string) bool {
	hashSecret := v.hashTool.BuildVerificationHash(verifyVerification.ID, secret)

	return verifyVerification.HashSecret == hashSecret
}
