package grpc

import (
	"context"
	"errors"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/shared"
	"github.com/errom502/verification-service/internal/usecase"

	verificationv1 "github.com/errom502/protolib/gen/verification-service/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
)

type verificationServer struct {
	verificationUsecase   VerificationUsecase
	verificationPresenter VerificationPresenter
	verificationv1.UnimplementedVerificationServiceServer
}

func NewVerificationServer(
	verificationUsecase VerificationUsecase,
	verificationPresenter VerificationPresenter,
) *verificationServer {
	return &verificationServer{
		verificationUsecase:   verificationUsecase,
		verificationPresenter: verificationPresenter,
	}
}

func (vs *verificationServer) Create(ctx context.Context, request *verificationv1.CreateRequest) (*verificationv1.CreateResponse, error) {
	id, err := vs.verificationUsecase.Create(
		ctx,
		&dto.NewVerification{
			UserExtID:    request.GetExtId(),
			ProviderType: vs.verificationPresenter.ProviderTypeToEntity(request.GetProviderType()),
			Target:       request.GetTarget(),
		},
	)

	if err != nil {
		switch {
		case errors.Is(err, shared.ErrEmptyInput):
			return nil, shared.NewApiError(codes.InvalidArgument, "empty input", err)
		case errors.Is(err, shared.ErrInvalidInput):
			return nil, shared.NewApiError(codes.InvalidArgument, "invalid input", err)
		case errors.Is(err, usecase.ErrExceededCreateLimit):
			return nil, shared.NewApiError(codes.ResourceExhausted, "exceeded create limit", err)
		case errors.Is(err, shared.ErrAlreadyExists):
			return nil, shared.NewApiError(codes.AlreadyExists, "verification with current target is pending", err)
		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	return &verificationv1.CreateResponse{
		Id: id.String(),
	}, nil
}

func (vs *verificationServer) Get(ctx context.Context, request *verificationv1.GetRequest) (*verificationv1.GetResponse, error) {
	verificationID, err := uuid.Parse(request.GetId())
	if err != nil {
		return nil, shared.NewApiError(codes.InvalidArgument, "invalid id", err)
	}
	verification, err := vs.verificationUsecase.GetByID(ctx, verificationID)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return nil, shared.NewApiError(codes.NotFound, "verification not found", err)
		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	return &verificationv1.GetResponse{
		Verification: vs.verificationPresenter.VerificationToProto(verification),
	}, nil
}

func (vs *verificationServer) Retry(ctx context.Context, request *verificationv1.RetryRequest) (*verificationv1.RetryResponse, error) {
	verificationID, err := uuid.Parse(request.GetId())
	if err != nil {
		return nil, shared.NewApiError(codes.InvalidArgument, "invalid id", err)
	}

	if err := vs.verificationUsecase.Retry(
		ctx,
		&dto.RetryVerification{
			ID: verificationID,
		},
	); err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return nil, shared.NewApiError(codes.NotFound, "verification not found", err)
		case errors.Is(err, usecase.ErrVerificationIsAlreadyVerified):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification is already verified", err)
		case errors.Is(err, usecase.ErrVerificaionIsPending):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification is pending", err)
		case errors.Is(err, usecase.ErrVerificaionRetry):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification is not available for retry", err)
		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	return &verificationv1.RetryResponse{}, nil
}

func (vs *verificationServer) Verify(ctx context.Context, request *verificationv1.VerifyRequest) (*verificationv1.VerifyResponse, error) {
	verificationID, err := uuid.Parse(request.GetId())
	if err != nil {
		return nil, shared.NewApiError(codes.InvalidArgument, "invalid id", err)
	}

	if err := vs.verificationUsecase.Verify(ctx,
		&dto.VerifyVerification{
			ID:         verificationID,
			HashSecret: request.GetHashSecret(),
		},
	); err != nil {
		switch {
		case errors.Is(err, shared.ErrNotFound):
			return nil, shared.NewApiError(codes.NotFound, "verification not found", err)
		case errors.Is(err, usecase.ErrVerificationIsAlreadyVerified):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification is already verified", err)
		case errors.Is(err, usecase.ErrVerificationFailed):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification failed", err)
		case errors.Is(err, usecase.ErrVerificationExpired):
			return nil, shared.NewApiError(codes.FailedPrecondition, "verification expired", err)
		case errors.Is(err, usecase.ErrSecretNotMatch):
			return nil, shared.NewApiError(codes.InvalidArgument, "secret is not match with provider type", err)

		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	return &verificationv1.VerifyResponse{}, nil
}

func (vs *verificationServer) Filter(ctx context.Context, request *verificationv1.FilterRequest) (*verificationv1.FilterResponse, error) {
	filters, err := vs.verificationPresenter.FiltersToDto(request)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrInvalidInput):
			return nil, shared.NewApiError(codes.InvalidArgument, "invalid input", err)
		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	verifications, total, err := vs.verificationUsecase.Filter(ctx, filters)
	if err != nil {
		switch {
		case errors.Is(err, shared.ErrInvalidInput):
			return nil, shared.NewApiError(codes.InvalidArgument, "invalid input", err)
		case errors.Is(err, shared.ErrEmptyInput):
			return nil, shared.NewApiError(codes.InvalidArgument, "empty input", err)
		default:
			return nil, shared.NewApiError(codes.Internal, "internal error", err)
		}
	}

	return &verificationv1.FilterResponse{
		Verifications: vs.verificationPresenter.VerificationsToProto(verifications),
		Total:         int32(total),
	}, nil
}
