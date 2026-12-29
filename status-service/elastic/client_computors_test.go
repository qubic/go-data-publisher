package elastic

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetFirstTickOfEpoch(t *testing.T) {
	body := `{ "hits": { "hits": [ { "_id": "x", "_source": { "epoch": 100, "tickNumber": 12345 } } ] } }`
	tick, err := newTestClient(t, http.StatusOK, body).WithComputors("computors").GetFirstTickOfEpoch(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, 12345, int(tick))
}

func TestGetFirstTickOfEpoch_noHits_returnsError(t *testing.T) {
	_, err := newTestClient(t, http.StatusOK, emptyHitsResponse).WithComputors("computors").GetFirstTickOfEpoch(context.Background(), 100)
	require.ErrorIs(t, err, ErrNoComputors)
}

func TestGetFirstTickOfEpoch_elasticError_returnsError(t *testing.T) {
	_, err := newTestClient(t, http.StatusNotFound, errorResponse).WithComputors("computors").GetFirstTickOfEpoch(context.Background(), 100)
	require.ErrorContains(t, err, "index_not_found_exception")
}
