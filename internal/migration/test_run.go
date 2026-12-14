package migration

import (
	"context"

	"github.com/google/uuid"
)

type testRunContextKey struct{}

// WithTestRunID binds newly queued migrations to an authenticated test request.
func WithTestRunID(ctx context.Context, id uuid.UUID) context.Context {
	return context.WithValue(ctx, testRunContextKey{}, id.String())
}
