package kariz

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorCode is a stable, machine-readable error code.
type ErrorCode string

const (
	CodeUnauthenticated    ErrorCode = "unauthenticated"
	CodePermissionDenied   ErrorCode = "permission_denied"
	CodeInvalidArgument    ErrorCode = "invalid_argument"
	CodeNotFound           ErrorCode = "not_found"
	CodeAlreadyExists      ErrorCode = "already_exists"
	CodeFailedPrecondition ErrorCode = "failed_precondition"
	CodeResourceExhausted  ErrorCode = "resource_exhausted"
	CodeUnavailable        ErrorCode = "unavailable"
	CodeTimeout            ErrorCode = "timeout"
	CodePayloadTooLarge    ErrorCode = "payload_too_large"
	CodeClosed             ErrorCode = "closed"
	CodeUnknown            ErrorCode = "unknown"
)

// Error is returned for every failed SDK request.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

func (e *Error) Error() string { return "kariz: " + string(e.Code) + ": " + e.Message }

func (e *Error) Unwrap() error { return e.Cause }

func invalid(format string, args ...any) error {
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(format, args...)}
}

var grpcCodes = map[codes.Code]ErrorCode{
	codes.Unauthenticated:    CodeUnauthenticated,
	codes.PermissionDenied:   CodePermissionDenied,
	codes.InvalidArgument:    CodeInvalidArgument,
	codes.NotFound:           CodeNotFound,
	codes.AlreadyExists:      CodeAlreadyExists,
	codes.FailedPrecondition: CodeFailedPrecondition,
	codes.ResourceExhausted:  CodeResourceExhausted,
	codes.Unavailable:        CodeUnavailable,
	codes.DeadlineExceeded:   CodeTimeout,
}

// fromGRPC converts a gRPC error into an Error, preserving SDK errors as-is.
func fromGRPC(err error) error {
	if err == nil {
		return nil
	}
	var karizErr *Error
	if errors.As(err, &karizErr) {
		return karizErr
	}
	s := status.Convert(err)
	code, ok := grpcCodes[s.Code()]
	if !ok {
		code = CodeUnknown
	}
	return &Error{Code: code, Message: s.Message(), Cause: err}
}

// ErrorCodeOf extracts the Code of an Error, or CodeUnknown for other errors.
func ErrorCodeOf(err error) ErrorCode {
	var karizErr *Error
	if errors.As(err, &karizErr) {
		return karizErr.Code
	}
	return CodeUnknown
}

// NonRetryableError marks a handler failure that skips retries and dead-letters
// the message immediately. Wrap an error with NonRetryable or check with errors.As.
type NonRetryableError struct {
	Err error
}

func (e *NonRetryableError) Error() string {
	if e.Err == nil {
		return "non-retryable error"
	}
	return e.Err.Error()
}

func (e *NonRetryableError) Unwrap() error { return e.Err }

// NonRetryable marks an error so the message goes to dead letters at once.
func NonRetryable(err error) error { return &NonRetryableError{Err: err} }

// IsNonRetryable reports whether err is marked as non-retryable.
func IsNonRetryable(err error) bool {
	var target *NonRetryableError
	return errors.As(err, &target)
}
