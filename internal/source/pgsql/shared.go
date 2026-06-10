package pgsql

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var (
	ErrRowsNotAffected  = errors.New("rows not affected")
	ErrVerificaionRetry = errors.New("verification is pending or verified")
)

const (
	requestTimeout                  = 30 * time.Second
	lockUntilInterval               = 1 * time.Minute
	defaultExpiredVerificationLimit = 100
)

const DefaultVerificationFilterLimit = 100

func MapToJson(m map[string]any) ([]byte, error) {
	if m == nil {
		return []byte("{}"), nil
	}

	bytes, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("MapToJson: failed to marshal map to jsonb: %w", err)
	}

	return bytes, nil
}
