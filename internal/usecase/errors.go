package usecase

import "errors"

var (
	ErrEmptyExtID                    = errors.New("empty ext id")
	ErrEmptyTarget                   = errors.New("empty target")
	ErrExceededCreateLimit           = errors.New("exceeded create limit")
	ErrVerificationIsAlreadyVerified = errors.New("verification is already verified")
	ErrVerificationExpired           = errors.New("verification expired")
	ErrVerificationFailed            = errors.New("verification failed")
	ErrVerificaionIsPending          = errors.New("verification is pending")
	ErrVerificaionRetry              = errors.New("verification is not available for retry")
	ErrInvalidEventType              = errors.New("invalid event type")
	ErrSecretNotMatch                = errors.New("secret not match")
)
