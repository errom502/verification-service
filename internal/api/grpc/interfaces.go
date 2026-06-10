package grpc

import (
	"context"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"

	verificationv1 "github.com/errom502/protolib/gen/verification-service/v1"
	"github.com/google/uuid"
)

type VerificationUsecase interface {
	Create(ctx context.Context, newVerification *dto.NewVerification) (uuid.UUID, error)
	GetByID(ctx context.Context, id uuid.UUID) (*entity.Verification, error)
	Retry(ctx context.Context, retryVerification *dto.RetryVerification) error
	Verify(ctx context.Context, verifyVerification *dto.VerifyVerification) error
	Filter(ctx context.Context, filters *dto.FilterVerifications) ([]*entity.Verification, int, error)
}

type VerificationPresenter interface {
	VerificationToProto(verification *entity.Verification) *verificationv1.Verification
	ProviderTypeToEntity(providerTypePb verificationv1.ProviderType) entity.ProviderType
	VerificationsToProto(verifications []*entity.Verification) []*verificationv1.Verification
	FiltersToDto(filtersPb *verificationv1.FilterRequest) (*dto.FilterVerifications, error)
}
