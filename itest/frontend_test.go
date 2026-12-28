package itest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/dynoinc/gh-go/client"
	"github.com/dynoinc/gh-go/internal/frontend"
	"github.com/dynoinc/gh-go/internal/sqlbackend"
)

type mockBackend struct {
	err error
}

func (m mockBackend) Put(context.Context, int64, string) error {
	return m.err
}

func (m mockBackend) Get(context.Context, int64) (string, error) {
	return "", m.err
}

func newTestBackend(t *testing.T) frontend.Backend {
	t.Helper()

	backend, cleanup, err := sqlbackend.New(t.Context())
	require.NoError(t, err)
	t.Cleanup(cleanup)

	return backend
}

// setupTestServer creates a gRPC test server with the given backend
func setupTestServer(t *testing.T, backend frontend.Backend) *client.Client {
	t.Helper()

	// Create in-memory gRPC server using bufconn
	lis := bufconn.Listen(1024 * 1024)

	s := frontend.NewServer(backend)
	t.Cleanup(s.Stop)

	// Start server in background
	go func() {
		if err := s.Serve(lis); err != nil {
			t.Logf("Server exited: %v", err)
		}
	}()

	// Create client using custom dialer for bufconn
	c, err := client.New(
		client.WithTarget("passthrough:///bufnet"),
		client.WithDialer(func(ctx context.Context, target string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, c.Close()) })

	return c
}

func TestBasic(t *testing.T) {
	c := setupTestServer(t, newTestBackend(t))

	key, value := int64(1), "value"

	// First Get should fail since key doesn't exist yet
	_, err := c.Get(t.Context(), key)
	require.Equal(t, codes.NotFound, status.Code(err))
	require.Equal(t, "key not found", status.Convert(err).Message())

	// Put the key-value pair
	err = c.Put(t.Context(), key, value)
	require.NoError(t, err)

	// Get should now succeed
	getResp, err := c.Get(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, value, getResp)
}

func TestKeyOverwrite(t *testing.T) {
	c := setupTestServer(t, newTestBackend(t))

	key := int64(42)

	// Put initial value
	err := c.Put(t.Context(), key, "first")
	require.NoError(t, err)

	// Verify initial value
	getResp, err := c.Get(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, "first", getResp)

	// Overwrite with new value (upsert behavior)
	err = c.Put(t.Context(), key, "second")
	require.NoError(t, err)

	// Verify updated value
	getResp, err = c.Get(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, "second", getResp)
}

func TestBackendErrors(t *testing.T) {
	for _, tc := range []struct {
		err     error
		code    codes.Code
		message string
	}{
		{errors.New("private database error"), codes.Internal, "internal server error"},
		{fmt.Errorf("private details: %w", context.Canceled), codes.Canceled, "context canceled"},
		{fmt.Errorf("private details: %w", context.DeadlineExceeded), codes.DeadlineExceeded, "context deadline exceeded"},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			c := setupTestServer(t, mockBackend{err: tc.err})

			putErr := c.Put(t.Context(), 1, "value")
			_, getErr := c.Get(t.Context(), 1)

			for _, err := range []error{putErr, getErr} {
				require.Equal(t, tc.code, status.Code(err))
				require.Equal(t, tc.message, status.Convert(err).Message())
			}
		})
	}
}
