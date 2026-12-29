package redis

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTicksClient_GetHighestTick(t *testing.T) {
	server := miniredis.RunT(t)
	client := TicksClient{rdb: redis.NewClient(&redis.Options{Addr: server.Addr()}), highestTickKey: "test-key"}
	defer client.Close()
	ctx := context.Background()

	_, err := client.GetHighestTick(ctx)
	require.ErrorContains(t, err, "no data found")

	server.HSet("test-key", "tickNumber", "1000")
	_, err = client.GetHighestTick(ctx)
	require.ErrorContains(t, err, "parsing epoch")

	server.HSet("test-key", "epoch", "100")
	tick, err := client.GetHighestTick(ctx)
	require.NoError(t, err)
	assert.Equal(t, domain.HighestTick{Epoch: 100, TickNumber: 1000}, tick)
}
