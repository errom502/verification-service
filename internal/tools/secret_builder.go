package tools

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"

	"github.com/errom502/verification-service/internal/entity"
	"github.com/errom502/verification-service/internal/shared"
)

const (
	emailSecretSize = 32
)

type secretBuilder struct {
}

func NewSecretBuilder() *secretBuilder {
	return &secretBuilder{}
}

func (s *secretBuilder) GenerateSecret(providerType entity.ProviderType) (string, error) {
	switch providerType {
	case entity.ProviderTypeEmail:
		return generateEmailSecret()
	default:
		return "", fmt.Errorf("secretBuilder.GenerateSecret: %w", shared.ErrInvalidProviderType)
	}
}

func generateEmailSecret() (string, error) {
	secretBytes := make([]byte, emailSecretSize)

	if _, err := rand.Read(secretBytes); err != nil {
		return "", fmt.Errorf("generateEmailSecret: %w", err)
	}

	return base64.RawURLEncoding.EncodeToString(secretBytes), nil
}
