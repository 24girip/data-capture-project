package domain

import (
	"errors"
	"fmt"
)

var (
	ErrUnauthorized    = errors.New("unauthorized: stockbit token expired or invalid")
	ErrRateLimited     = errors.New("rate limited by upstream")
	ErrUpstreamFailure = errors.New("upstream server failure")
	ErrNotFound        = errors.New("resource not found")
)

// HTTPStatusError preserves upstream HTTP status and a truncated body snippet
// alongside a sentinel domain error for retry/abort decisions.
type HTTPStatusError struct {
	StatusCode int
	Body       string
	Err        error
}

func (e *HTTPStatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("HTTP %d: %v", e.StatusCode, e.Err)
	}
	return fmt.Sprintf("HTTP %d: %v (%s)", e.StatusCode, e.Err, e.Body)
}

func (e *HTTPStatusError) Unwrap() error {
	return e.Err
}
