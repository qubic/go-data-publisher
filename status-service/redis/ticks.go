package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/redis/go-redis/v9"
)

type TicksClientCfg struct {
	MasterName        string
	SentinelAddresses []string
	SentinelPassword  string
	Password          string
	Db                int
	HighestTickKey    string
}

// TicksClient reads the highest ingested tick that is published by the tick data consumer.
type TicksClient struct {
	rdb            *redis.Client
	highestTickKey string
}

func NewTicksClient(cfg TicksClientCfg) *TicksClient {
	return &TicksClient{
		rdb: redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       cfg.MasterName,
			SentinelAddrs:    cfg.SentinelAddresses,
			SentinelPassword: cfg.SentinelPassword,
			Password:         cfg.Password,
			DB:               cfg.Db,
			ReadTimeout:      3 * time.Second,
			WriteTimeout:     3 * time.Second,
		}),
		highestTickKey: cfg.HighestTickKey,
	}
}

func (c *TicksClient) GetHighestTick(ctx context.Context) (domain.HighestTick, error) {
	values, err := c.rdb.HGetAll(ctx, c.highestTickKey).Result()
	if err != nil {
		return domain.HighestTick{}, fmt.Errorf("reading key [%s]: %w", c.highestTickKey, err)
	}
	if len(values) == 0 {
		return domain.HighestTick{}, fmt.Errorf("no data found for key [%s]", c.highestTickKey)
	}
	tickNumber, err := strconv.ParseUint(values["tickNumber"], 10, 32)
	if err != nil {
		return domain.HighestTick{}, fmt.Errorf("parsing tick number: %w", err)
	}
	epoch, err := strconv.ParseUint(values["epoch"], 10, 32)
	if err != nil {
		return domain.HighestTick{}, fmt.Errorf("parsing epoch: %w", err)
	}
	return domain.HighestTick{Epoch: uint32(epoch), TickNumber: uint32(tickNumber)}, nil
}

func (c *TicksClient) Close() error {
	return c.rdb.Close()
}
