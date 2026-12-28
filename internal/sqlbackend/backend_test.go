package sqlbackend

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

func TestConcurrentAccess(t *testing.T) {
	b, err := New(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, b.Close(t.Context())) }()

	var g errgroup.Group
	for key := range int64(32) {
		g.Go(func() error { return b.Put(t.Context(), key, "value") })
	}
	require.NoError(t, g.Wait())

	for key := range int64(32) {
		value, err := b.Get(t.Context(), key)
		require.NoError(t, err)
		require.Equal(t, "value", value)
	}
}
