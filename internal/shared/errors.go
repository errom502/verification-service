package shared

import (
	"errors"
	"fmt"
	"strings"

	"github.com/hashicorp/go-multierror"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	LocalizeLocale = "ru-RU"
	defaultMessage = "Что-то пошло не так. Попробуйте еще раз."
)

var (
	ErrNotFound            = errors.New("resource not found")
	ErrEmptyInput          = errors.New("empty input")
	ErrInvalidProviderType = errors.New("invalid provider type")
	ErrInvalidInput        = errors.New("invalid input")
	ErrAlreadyExists       = errors.New("already exists")
)

type apiError struct {
	Code            codes.Code
	Message         string
	Err             *multierror.Error
	localizeMessage *errdetails.LocalizedMessage
	Details         []proto.Message
}

func NewApiError(code codes.Code, msg string, errs ...error) *apiError {
	var err *multierror.Error
	if len(errs) > 0 {
		err = &multierror.Error{
			ErrorFormat: func(errs []error) string {
				var stringErrs []string
				for _, err := range errs {
					stringErrs = append(stringErrs, err.Error())
				}
				return strings.Join(stringErrs, "; ")
			},
		}
		err = multierror.Append(err, errs...)
	}

	return &apiError{
		Code:    code,
		Message: msg,
		Err:     err,
	}
}

func (e *apiError) Error() string {
	if e.Message != "" && e.Err != nil {
		return fmt.Sprintf("%s: %s", e.Message, e.Err)
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}

	return "error message not specified"
}

// GRPCStatus создает gRPC-ответ
//
//	Если error имеет данный метод, то он используется для вывода ошибки.
//	Позволяет скрывать ошибку Err из вывода gRPC (путем разделения Error() и GRPCStatus()).
//
//	Если Message не был указан, то выводит "Что-то пошло не так. Попробуйте еще раз."
func (e *apiError) GRPCStatus() *status.Status {
	if e.Message == "" {
		e.Message = defaultMessage
	}

	return status.New(e.Code, e.Message)
}

func (e *apiError) WithDetails(details ...proto.Message) *apiError {
	e.Details = append(e.Details, details...)
	return e
}

func (e *apiError) WithLocalizedMessage(msg string) *apiError {
	if msg == "" {
		return e
	}
	e.localizeMessage = &errdetails.LocalizedMessage{
		Locale:  LocalizeLocale,
		Message: msg,
	}

	return e
}
