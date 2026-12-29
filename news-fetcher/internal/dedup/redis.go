package dedup

import (
	"context"
	"fmt"
	"net"
	"news-fetcher/internal/model"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisDeduplicator implements Deduplicator backed by Redis Stack via go-redis/v9
// with connection pooling and pipelining.
//   - Exact SHA-256 keys stored with TTL via SET NX EX / EXISTS.
//   - Active 64-bit SimHash fingerprints stored in a ZSET scored by expiration unix timestamp.
type RedisDeduplicator struct {
	client      *redis.Client
	ttl         time.Duration
	maxDistance int
}

const simhashZSetKey = "dedup:l1:simhash_zset"

func NewRedisDeduplicator(host string, port string, ttl time.Duration, password ...string) *RedisDeduplicator {
	if host == "" {
		host = "localhost"
	}
	if port == "" {
		port = "6379"
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	var pw string
	if len(password) > 0 {
		pw = password[0]
	}

	client := redis.NewClient(&redis.Options{
		Addr:         net.JoinHostPort(host, port),
		Password:     pw,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	return &RedisDeduplicator{
		client:      client,
		ttl:         ttl,
		maxDistance: DefaultSimHashMaxHammingDistance,
	}
}

func (r *RedisDeduplicator) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

func (r *RedisDeduplicator) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *RedisDeduplicator) IsDuplicate(ctx context.Context, key string) (bool, error) {
	redisKey := "dedup:l1:sha256:" + key
	// SetNX returns true if key was newly set, false if it already existed.
	set, err := r.client.SetNX(ctx, redisKey, "1", r.ttl).Result()
	if err != nil {
		return false, err
	}
	return !set, nil
}

func (r *RedisDeduplicator) CheckArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error) {
	shaKey := ComputeSHA256Key(article.GetTitle(), article.GetUrl())
	redisKey := "dedup:l1:sha256:" + shaKey

	// 1. Read-only check for exact SHA-256 key (does NOT mark seen yet)
	exists, err := r.client.Exists(ctx, redisKey).Result()
	if err != nil {
		return false, "", err
	}
	if exists == 1 {
		return true, "sha256", nil
	}

	// 2. Check 64-bit SimHash near-duplicate against active fingerprints in Redis ZSET
	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())
	if sim == 0 {
		return false, "", nil
	}

	nowUnix := strconv.FormatInt(time.Now().Unix(), 10)
	pipe := r.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, simhashZSetKey, "-inf", nowUnix)
	zrangeCmd := pipe.ZRange(ctx, simhashZSetKey, 0, -1)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, "", err
	}

	for _, hexVal := range zrangeCmd.Val() {
		existingHash, parseErr := strconv.ParseUint(hexVal, 16, 64)
		if parseErr != nil {
			continue
		}
		if HammingDistance(sim, existingHash) <= r.maxDistance {
			return true, "simhash", nil
		}
	}

	return false, "", nil
}

func (r *RedisDeduplicator) MarkArticleSeen(ctx context.Context, article *model.Article) error {
	shaKey := ComputeSHA256Key(article.GetTitle(), article.GetUrl())
	redisKey := "dedup:l1:sha256:" + shaKey
	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())

	pipe := r.client.Pipeline()
	pipe.Set(ctx, redisKey, "1", r.ttl)
	if sim != 0 {
		expUnix := float64(time.Now().Add(r.ttl).Unix())
		simHex := fmt.Sprintf("%016x", sim)
		pipe.ZAdd(ctx, simhashZSetKey, redis.Z{Score: expUnix, Member: simHex})
		pipe.Expire(ctx, simhashZSetKey, r.ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (r *RedisDeduplicator) IsArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error) {
	isDup, reason, err := r.CheckArticleDuplicate(ctx, article)
	if err != nil {
		return false, "", err
	}
	if isDup {
		if reason == "simhash" {
			_ = r.MarkArticleSeen(ctx, article)
		}
		return true, reason, nil
	}
	if err := r.MarkArticleSeen(ctx, article); err != nil {
		return false, "", err
	}
	return false, "", nil
}
