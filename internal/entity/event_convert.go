package entity

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

func (v *VerificationCreatedEvent) FromOutboxEvent(outboxEvent *OutboxEvent) error {
	if outboxEvent == nil {
		return nil
	}

	verificationIDString, ok := outboxEvent.Payload["verification_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid verification: %v", verificationIDString)
	}

	verificationID, err := uuid.Parse(verificationIDString)
	if err != nil {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: failed to parse verificationID: %w", err)
	}

	if verificationID == uuid.Nil {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid verificationID: %v", verificationIDString)
	}

	userExtID, ok := outboxEvent.Payload["user_ext_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid userExtID type: %T", userExtID)
	}

	providerType, ok := outboxEvent.Payload["provider_type"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid providerType type: %T", providerType)
	}

	if validatedProviderType := providerTypeFromString(providerType); validatedProviderType == ProviderTypeInvalid {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid providerType value: %v", providerType)
	}

	targetValue, ok := outboxEvent.Payload["target_value"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid targetValue type: %T", targetValue)
	}

	secret, ok := outboxEvent.Payload["secret"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid secret type: %T", secret)
	}

	expiresAs, ok := outboxEvent.Payload["expires_at"].(string)
	if !ok {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: invalid expiresAt type: %T", expiresAs)
	}

	expiresAt, err := time.Parse(time.RFC3339, expiresAs)
	if err != nil {
		return fmt.Errorf("VerificationCreatedEvent.FromOutboxEvent: failed to parse expiresAt: %w", err)
	}

	v.EventID = outboxEvent.ID
	v.VerificationID = verificationID
	v.UserExtID = userExtID
	v.ProviderType = providerType
	v.TargetValue = targetValue
	v.Secret = secret
	v.ExpiresAt = expiresAt

	return nil
}

func (v *VerificationDeliveryFailedEvent) FromOutboxEvent(outboxEvent *OutboxEvent) error {
	if outboxEvent == nil {
		return nil
	}

	verificationIDString, ok := outboxEvent.Payload["verification_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationDeliveryFailedEvent.FromOutboxEvent: invalid verification: %v", verificationIDString)
	}

	verificationID, err := uuid.Parse(verificationIDString)
	if err != nil {
		return fmt.Errorf("VerificationDeliveryFailedEvent.FromOutboxEvent: failed to parse verificationID: %w", err)
	}

	if verificationID == uuid.Nil {
		return fmt.Errorf("VerificationDeliveryFailedEvent.FromOutboxEvent: invalid verificationID: %v", verificationIDString)
	}

	reason, ok := outboxEvent.Payload["reason"].(string)
	if !ok {
		return fmt.Errorf("VerificationDeliveryFailedEvent.FromOutboxEvent: invalid reason type: %T", reason)
	}

	v.EventID = outboxEvent.ID
	v.VerificationID = verificationID
	v.Reason = reason

	return nil
}

func (v *VerificationVerifiedEvent) FromOutboxEvent(outboxEvent *OutboxEvent) error {
	if outboxEvent == nil {
		return nil
	}

	verificationIDString, ok := outboxEvent.Payload["verification_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid verification: %v", verificationIDString)
	}

	verificationID, err := uuid.Parse(verificationIDString)
	if err != nil {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: failed to parse verificationID: %w", err)
	}

	if verificationID == uuid.Nil {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid verificationID: %v", verificationIDString)
	}

	userExtID, ok := outboxEvent.Payload["user_ext_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid userExtID type: %T", userExtID)
	}

	providerType, ok := outboxEvent.Payload["provider_type"].(string)
	if !ok {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid providerType type: %T", providerType)
	}

	if validatedProviderType := providerTypeFromString(providerType); validatedProviderType == ProviderTypeInvalid {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid providerType value: %v", providerType)
	}

	targetValue, ok := outboxEvent.Payload["target_value"].(string)
	if !ok {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid targetValue type: %T", targetValue)
	}

	verifiedAt, ok := outboxEvent.Payload["verified_at"].(string)
	if !ok {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: invalid verifiedAt type: %T", verifiedAt)
	}

	verifiedAtTime, err := time.Parse(time.RFC3339, verifiedAt)
	if err != nil {
		return fmt.Errorf("VerificationVerifiedEvent.FromOutboxEvent: failed to parse verifiedAt: %w", err)
	}

	v.EventID = outboxEvent.ID
	v.VerificationID = verificationID
	v.UserExtID = userExtID
	v.ProviderType = providerType
	v.TargetValue = targetValue
	v.VerifiedAt = verifiedAtTime

	return nil
}

func (v *VerificationFailedEvent) FromOutboxEvent(outboxEvent *OutboxEvent) error {
	if outboxEvent == nil {
		return nil
	}

	verificationIDString, ok := outboxEvent.Payload["verification_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid verification: %v", verificationIDString)
	}

	verificationID, err := uuid.Parse(verificationIDString)
	if err != nil {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: failed to parse verificationID: %w", err)
	}

	if verificationID == uuid.Nil {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid verificationID: %v", verificationIDString)
	}

	userExtID, ok := outboxEvent.Payload["user_ext_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid userExtID type: %T", userExtID)
	}

	providerType, ok := outboxEvent.Payload["provider_type"].(string)
	if !ok {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid providerType type: %T", providerType)
	}

	if validatedProviderType := providerTypeFromString(providerType); validatedProviderType == ProviderTypeInvalid {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid providerType value: %v", providerType)
	}

	targetValue, ok := outboxEvent.Payload["target_value"].(string)
	if !ok {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid targetValue type: %T", targetValue)
	}

	reason, ok := outboxEvent.Payload["reason"].(string)
	if !ok {
		return fmt.Errorf("VerificationFailedEvent.FromOutboxEvent: invalid reason type: %T", reason)
	}

	v.EventID = outboxEvent.ID
	v.VerificationID = verificationID
	v.UserExtID = userExtID
	v.ProviderType = providerType
	v.TargetValue = targetValue
	v.Reason = reason

	return nil
}

func (v *VerificationExpiredEvent) FromOutboxEvent(outboxEvent *OutboxEvent) error {
	if outboxEvent == nil {
		return nil
	}

	verificationIDString, ok := outboxEvent.Payload["verification_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid verification: %v", verificationIDString)
	}

	verificationID, err := uuid.Parse(verificationIDString)
	if err != nil {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: failed to parse verificationID: %w", err)
	}

	if verificationID == uuid.Nil {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid verificationID: %v", verificationIDString)
	}

	userExtID, ok := outboxEvent.Payload["user_ext_id"].(string)
	if !ok {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid userExtID type: %T", userExtID)
	}

	providerType, ok := outboxEvent.Payload["provider_type"].(string)
	if !ok {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid providerType type: %T", providerType)
	}

	if validatedProviderType := providerTypeFromString(providerType); validatedProviderType == ProviderTypeInvalid {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid providerType value: %v", providerType)
	}

	targetValue, ok := outboxEvent.Payload["target_value"].(string)
	if !ok {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid targetValue type: %T", targetValue)
	}

	expiredAtValue, ok := outboxEvent.Payload["expired_at"]
	if !ok {
		return errors.New("VerificationExpiredEvent.FromOutboxEvent: expired_at not found")
	}

	expiredAt, ok := expiredAtValue.(string)
	if !ok {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: invalid expiredAt type: %T", expiredAtValue)
	}

	expiredAtParsed, err := time.Parse(time.RFC3339, expiredAt)
	if err != nil {
		return fmt.Errorf("VerificationExpiredEvent.FromOutboxEvent: failed to parse expiredAt: %w", err)
	}

	v.EventID = outboxEvent.ID
	v.VerificationID = verificationID
	v.UserExtID = userExtID
	v.ProviderType = providerType
	v.TargetValue = targetValue
	v.ExpiredAt = expiredAtParsed

	return nil
}
