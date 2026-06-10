package nats

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/tools"

	"github.com/nats-io/nats.go/jetstream"
)

type producer struct {
	js                          jetstream.JetStream
	verificationCreatedSubject  string
	verificationVerifiedSubject string
	verificationFailedSubject   string
	verificationExpiredSubject  string
	logger                      tools.Logger
}

func NewProducer(
	js jetstream.JetStream,
	verificationCreatedSubject string,
	verificationVerifiedSubject string,
	verificationFailedSubject string,
	verificationExpiredSubject string,
	logger tools.Logger,
) *producer {
	return &producer{
		js:                          js,
		verificationCreatedSubject:  verificationCreatedSubject,
		verificationVerifiedSubject: verificationVerifiedSubject,
		verificationFailedSubject:   verificationFailedSubject,
		verificationExpiredSubject:  verificationExpiredSubject,
		logger:                      logger,
	}
}

// PublishVerificationCreated публикует событие о создании верификации.
func (p *producer) PublishVerificationCreated(ctx context.Context, event *entity.VerificationCreatedEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationCreated: failed to marshal event: %w", err)
	}

	_, err = p.js.Publish(ctx, fmt.Sprintf(p.verificationCreatedSubject, event.ProviderType), data)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationCreated: failed to publish event: %w", err)
	}

	return nil
}

// PublishVerificationVerified публикует событие об успешной верификации.
func (p *producer) PublishVerificationVerified(ctx context.Context, event *entity.VerificationVerifiedEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationVerified: failed to marshal event: %w", err)
	}

	_, err = p.js.Publish(ctx, p.verificationVerifiedSubject, data)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationVerified: failed to publish event:%w", err)
	}

	return nil
}

// PublishVerificationFailed публикует событие о неудачной верификации.
func (p *producer) PublishVerificationFailed(ctx context.Context, event *entity.VerificationFailedEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationFailed: failed to marshal event: %w", err)
	}

	_, err = p.js.Publish(ctx, p.verificationFailedSubject, data)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationFailed: failed to publish event:%w", err)
	}

	return nil
}

// PublishVerificationExpired публикует событие об истечении срока действия верификации.
func (p *producer) PublishVerificationExpired(ctx context.Context, event *entity.VerificationExpiredEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationExpired: failed to marshal event: %w", err)
	}

	_, err = p.js.Publish(ctx, p.verificationExpiredSubject, data)
	if err != nil {
		return fmt.Errorf("producer.PublishVerificationExpired: failed to publish event:%w", err)
	}

	return nil
}
