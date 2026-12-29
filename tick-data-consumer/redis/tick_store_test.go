package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTickStore_UpdateHighestTick(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	store := NewTickStore(client, "test-key", time.Second)
	ctx := context.Background()

	require.NoError(t, store.UpdateHighestTick(ctx, 100, 999))
	assert.Equal(t, "999", server.HGet("test-key", "tickNumber"))
	assert.Equal(t, "100", server.HGet("test-key", "epoch"))

	// compared as number and not as string
	require.NoError(t, store.UpdateHighestTick(ctx, 101, 1000))
	assert.Equal(t, "1000", server.HGet("test-key", "tickNumber"))
	assert.Equal(t, "101", server.HGet("test-key", "epoch"))
}

func TestTickStore_UpdateHighestTick_givenLowerTick_thenIgnore(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	store := NewTickStore(client, "test-key", time.Second)
	ctx := context.Background()

	require.NoError(t, store.UpdateHighestTick(ctx, 101, 1000))
	require.NoError(t, store.UpdateHighestTick(ctx, 100, 999))
	assert.Equal(t, "1000", server.HGet("test-key", "tickNumber"))
	assert.Equal(t, "101", server.HGet("test-key", "epoch"))
}

func TestTickStore_UpdateHighestTick_givenRedisDown_thenError(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	server.Close()

	store := NewTickStore(client, "test-key", 200*time.Millisecond)
	require.Error(t, store.UpdateHighestTick(context.Background(), 1, 1))
}
