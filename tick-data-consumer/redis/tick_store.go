package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Never moves backwards, so replayed or re-published ticks and concurrently running consumers are harmless.
var updateHighestTick = redis.NewScript(`
local current = tonumber(redis.call('HGET', KEYS[1], 'tickNumber') or '0')
if tonumber(ARGV[1]) <= current then
  return 0
end
redis.call('HSET', KEYS[1], 'tickNumber', ARGV[1], 'epoch', ARGV[2])
return 1
`)

// TickStore publishes the highest tick that was ingested into elastic. The status service reads it.
type TickStore struct {
	rdb     redis.UniversalClient
	key     string
	timeout time.Duration
}

func NewTickStore(rdb redis.UniversalClient, key string, timeout time.Duration) *TickStore {
	return &TickStore{rdb: rdb, key: key, timeout: timeout}
}

func (s *TickStore) UpdateHighestTick(ctx context.Context, epoch, tickNumber uint32) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	err := updateHighestTick.Run(ctx, s.rdb, []string{s.key}, tickNumber, epoch).Err()
	if err != nil {
		return fmt.Errorf("updating highest tick [%d] for key [%s]: %w", tickNumber, s.key, err)
	}
	return nil
}
