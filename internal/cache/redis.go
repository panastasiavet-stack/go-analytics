package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	listKey    = "events:recent"
	listCap    = 50
	defaultTTL = 10 * time.Minute
)

var ErrDisabled = errors.New("cache: redis disabled")

type Cache struct {
	rdb *redis.Client
}

func New(addr string) *Cache {
	if addr == "" {
		return &Cache{}
	}
	return &Cache{
		rdb: redis.NewClient(&redis.Options{
			Addr:         addr,
			DialTimeout:  2 * time.Second,
			ReadTimeout:  200 * time.Millisecond,
			WriteTimeout: 200 * time.Millisecond,
			PoolSize:     64,
		}),
	}
}

func (c *Cache) Enabled() bool {
	return c.rdb != nil
}

func (c *Cache) Ping(ctx context.Context) error {
	if c.rdb == nil {
		return ErrDisabled
	}
	return c.rdb.Ping(ctx).Err()
}

func (c *Cache) SaveEvent(ctx context.Context, payload []byte) error {
	if c.rdb == nil {
		return ErrDisabled
	}
	pipe := c.rdb.TxPipeline()
	pipe.LPush(ctx, listKey, payload)
	pipe.LTrim(ctx, listKey, 0, listCap-1)
	pipe.Expire(ctx, listKey, defaultTTL)
	_, err := pipe.Exec(ctx)
	return err
}

func (c *Cache) LoadRecent(ctx context.Context, limit int) ([][]byte, error) {
	if c.rdb == nil {
		return nil, ErrDisabled
	}
	if limit > listCap {
		limit = listCap
	}
	items, err := c.rdb.LRange(ctx, listKey, 0, int64(limit-1)).Result()
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(items))
	for i, s := range items {
		out[i] = []byte(s)
	}
	return out, nil
}

func (c *Cache) Close() error {
	if c.rdb == nil {
		return nil
	}
	return c.rdb.Close()
}
