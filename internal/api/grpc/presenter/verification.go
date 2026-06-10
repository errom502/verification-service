package presenter

import (
	"fmt"

	"github.com/errom502/verification-service/internal/dto"
	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"

	verificationv1 "github.com/errom502/protolib/gen/verification-service/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type verificationPresenter struct {
}

func NewVerificationPresenter() *verificationPresenter {
	return &verificationPresenter{}
}

func (v *verificationPresenter) FiltersToDto(filtersPb *verificationv1.FilterRequest) (*dto.FilterVerifications, error) {
	if filtersPb == nil {
		return nil, nil
	}

	filters := &dto.FilterVerifications{
		Filters: &dto.Filters{},
	}

	if len(filtersPb.GetIds()) > 0 {
		ids := make([]uuid.UUID, 0, len(filtersPb.GetIds()))
		for _, idPb := range filtersPb.GetIds() {
			id, err := uuid.Parse(idPb)
			if err != nil {
				return nil, fmt.Errorf("verificationPresenter.FiltersToDto: invalid id: %w", shared.ErrInvalidInput)
			}
			ids = append(ids, id)
		}
		filters.Filters.IDs = ids
	}

	if len(filtersPb.GetExtIds()) > 0 {
		filters.Filters.ExtIDs = filtersPb.GetExtIds()
	}

	if len(filtersPb.GetTargets()) > 0 {
		filters.Filters.Targets = filtersPb.GetTargets()
	}

	if len(filtersPb.GetStatuses()) > 0 {
		statuses := make([]entity.VerificationStatus, 0, len(filtersPb.GetStatuses()))
		for _, statusPb := range filtersPb.GetStatuses() {
			status := v.verificationStatusToEntity(statusPb)
			if status == entity.VerificationStatusInvalid {
				return nil, fmt.Errorf("verificationPresenter.FiltersToDto: invalid status: %w", shared.ErrInvalidInput)
			}
			statuses = append(statuses, status)
			filters.Filters.Statuses = statuses
		}
	}

	if filtersPb.ProviderType != nil {
		providerTypeEntity := v.ProviderTypeToEntity(filtersPb.GetProviderType())
		if providerTypeEntity == entity.ProviderTypeInvalid {
			return nil, fmt.Errorf("verificationPresenter.FiltersToDto: invalid provider type: %w", shared.ErrInvalidInput)
		}
		filters.Filters.ProviderType = &providerTypeEntity
	}

	if filtersPb.GetLimit() > 0 || filtersPb.GetOffset() > 0 {
		filters.Pagination = &dto.Pagination{
			Limit:  int(filtersPb.GetLimit()),
			Offset: int(filtersPb.GetOffset()),
		}
	}

	return filters, nil
}

func (v *verificationPresenter) VerificationsToProto(verifications []*entity.Verification) []*verificationv1.Verification {
	if len(verifications) == 0 {
		return nil
	}

	verificationsPb := make([]*verificationv1.Verification, 0, len(verifications))
	for _, verification := range verifications {
		if verificationPb := v.VerificationToProto(verification); verificationPb != nil {
			verificationsPb = append(verificationsPb, verificationPb)
		}
	}

	return verificationsPb
}

func (v *verificationPresenter) VerificationToProto(verification *entity.Verification) *verificationv1.Verification {
	if verification == nil {
		return nil
	}

	var verifiedAt *timestamppb.Timestamp

	if verification.VerifiedAt != nil {
		verifiedAt = timestamppb.New(*verification.VerifiedAt)
	}

	return &verificationv1.Verification{
		Id:           verification.ID.String(),
		ExtId:        verification.UserExtID,
		ProviderType: v.providerTypeToPb(verification.ProviderType),
		Target:       verification.Target,
		Status:       v.verificationStatusToProto(verification.Status),
		ExpiresAt:    timestamppb.New(verification.ExpiresAt),
		VerifiedAt:   verifiedAt,
		CreatedAt:    timestamppb.New(verification.CreatedAt),
	}
}

func (v *verificationPresenter) verificationStatusToProto(status entity.VerificationStatus) verificationv1.VerificationStatus {
	switch status {
	case entity.VerificationStatusPending:
		return verificationv1.VerificationStatus_VERIFICATION_STATUS_PENDING
	case entity.VerificationStatusVerified:
		return verificationv1.VerificationStatus_VERIFICATION_STATUS_VERIFIED
	case entity.VerificationStatusFailed:
		return verificationv1.VerificationStatus_VERIFICATION_STATUS_FAILED
	case entity.VerificationStatusExpired:
		return verificationv1.VerificationStatus_VERIFICATION_STATUS_EXPIRED
	default:
		return verificationv1.VerificationStatus_VERIFICATION_STATUS_INVALID
	}
}

func (v *verificationPresenter) verificationStatusToEntity(statusPb verificationv1.VerificationStatus) entity.VerificationStatus {
	switch statusPb {
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_PENDING:
		return entity.VerificationStatusPending
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_VERIFIED:
		return entity.VerificationStatusVerified
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_FAILED:
		return entity.VerificationStatusFailed
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_EXPIRED:
		return entity.VerificationStatusExpired
	default:
		return entity.VerificationStatusInvalid
	}
}

func (v *verificationPresenter) providerTypeToPb(providerType entity.ProviderType) verificationv1.ProviderType {
	switch providerType {
	case entity.ProviderTypeEmail:
		return verificationv1.ProviderType_PROVIDER_TYPE_EMAIL
	default:
		return verificationv1.ProviderType_PROVIDER_TYPE_INVALID
	}
}

func (v *verificationPresenter) ProviderTypeToEntity(providerTypePb verificationv1.ProviderType) entity.ProviderType {
	switch providerTypePb {
	case verificationv1.ProviderType_PROVIDER_TYPE_EMAIL:
		return entity.ProviderTypeEmail
	default:
		return entity.ProviderTypeInvalid
	}
}
