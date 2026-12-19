package bucklite

import (
	"errors"
	"fmt"
)

// ErrorCode matches the unified error taxonomy in docs/api-reference.md.
type ErrorCode string

const (
	ErrFenced             ErrorCode = "ERR_FENCED"
	ErrNotFound           ErrorCode = "ERR_NOT_FOUND"
	ErrAlreadyExists      ErrorCode = "ERR_ALREADY_EXISTS"
	ErrReadOnly           ErrorCode = "ERR_READ_ONLY"
	ErrCorruptChunk       ErrorCode = "ERR_CORRUPT_CHUNK"
	ErrUnsupportedVersion ErrorCode = "ERR_UNSUPPORTED_VERSION"
	ErrStorage            ErrorCode = "ERR_STORAGE"
	ErrInvalidInput       ErrorCode = "ERR_INVALID_INPUT"
	ErrSqlite             ErrorCode = "ERR_SQLITE"
	ErrInternal           ErrorCode = "ERR_INTERNAL"
)

// Error is a structured Bucklite error carrying a machine-readable Code.
type Error struct {
	Code    ErrorCode
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// IsCode reports whether err is a Bucklite *Error with the given code.
func IsCode(err error, code ErrorCode) bool {
	var berr *Error
	return errors.As(err, &berr) && berr.Code == code
}
