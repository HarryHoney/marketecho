package dedup

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"news-fetcher/internal/model"
	"strconv"
	"strings"
	"time"
)

// RedisDeduplicator implements Deduplicator backed by Redis Stack using
// SHA-256 exact keys and a sorted set (ZSET) scored by expiration unix timestamp
// for active 64-bit SimHash fingerprints.
type RedisDeduplicator struct {
	addr        string
	password    string
	ttl         time.Duration
	maxDistance int
	dialTimeout time.Duration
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
	return &RedisDeduplicator{
		addr:        net.JoinHostPort(host, port),
		password:    pw,
		ttl:         ttl,
		maxDistance: DefaultSimHashMaxHammingDistance,
		dialTimeout: 3 * time.Second,
	}
}

func (r *RedisDeduplicator) Ping(ctx context.Context) error {
	resp, err := r.execCommand(ctx, "PING")
	if err != nil {
		return err
	}
	if resp != "PONG" {
		return fmt.Errorf("unexpected redis PING response: %q", resp)
	}
	return nil
}

func (r *RedisDeduplicator) IsDuplicate(ctx context.Context, key string) (bool, error) {
	redisKey := "dedup:l1:sha256:" + key
	ttlSeconds := strconv.Itoa(int(r.ttl.Seconds()))

	resp, err := r.execCommand(ctx, "SET", redisKey, "1", "NX", "EX", ttlSeconds)
	if err != nil {
		return false, err
	}
	return resp == "", nil
}

func (r *RedisDeduplicator) CheckArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error) {
	shaKey := ComputeSHA256Key(article.GetTitle(), article.GetUrl())
	redisKey := "dedup:l1:sha256:" + shaKey

	// 1. Read-only check for exact SHA-256 key (does NOT mark seen yet)
	existsResp, err := r.execCommand(ctx, "EXISTS", redisKey)
	if err != nil {
		return false, "", err
	}
	if existsResp == "1" {
		return true, "sha256", nil
	}

	// 2. Check 64-bit SimHash near-duplicate against active fingerprints in Redis ZSET
	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())
	if sim == 0 {
		return false, "", nil
	}

	nowUnix := time.Now().Unix()
	_, _ = r.execCommand(ctx, "ZREMRANGEBYSCORE", simhashZSetKey, "-inf", strconv.FormatInt(nowUnix, 10))

	existingHexList, err := r.execArrayCommand(ctx, "ZRANGE", simhashZSetKey, "0", "-1")
	if err != nil {
		return false, "", err
	}

	for _, hexVal := range existingHexList {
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
	ttlSeconds := strconv.Itoa(int(r.ttl.Seconds()))

	if _, err := r.execCommand(ctx, "SET", redisKey, "1", "EX", ttlSeconds); err != nil {
		return err
	}

	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())
	if sim != 0 {
		expUnix := time.Now().Add(r.ttl).Unix()
		simHex := fmt.Sprintf("%016x", sim)
		if _, err := r.execCommand(ctx, "ZADD", simhashZSetKey, strconv.FormatInt(expUnix, 10), simHex); err != nil {
			return err
		}
		_, _ = r.execCommand(ctx, "EXPIRE", simhashZSetKey, ttlSeconds)
	}
	return nil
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

func (r *RedisDeduplicator) dialAndAuth(ctx context.Context) (net.Conn, *bufio.Reader, error) {
	d := net.Dialer{Timeout: r.dialTimeout}
	conn, err := d.DialContext(ctx, "tcp", r.addr)
	if err != nil {
		return nil, nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(r.dialTimeout))
	}
	reader := bufio.NewReader(conn)

	if r.password != "" {
		if err := writeRESPCommand(conn, "AUTH", r.password); err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
		if _, err := readRESPString(reader); err != nil {
			_ = conn.Close()
			return nil, nil, fmt.Errorf("redis auth failed: %w", err)
		}
	}
	return conn, reader, nil
}

func writeRESPCommand(w io.Writer, args ...string) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, arg := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}
	_, err := io.WriteString(w, sb.String())
	return err
}

func readRESPString(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return "", fmt.Errorf("empty RESP response")
	}

	switch line[0] {
	case '+': // Simple string
		return line[1:], nil
	case ':': // Integer
		return line[1:], nil
	case '-': // Error
		return "", fmt.Errorf("redis error: %s", line[1:])
	case '$': // Bulk string
		length, err := strconv.Atoi(line[1:])
		if err != nil {
			return "", err
		}
		if length < 0 {
			return "", nil // Nil bulk string
		}
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(reader, buf); err != nil {
			return "", err
		}
		return string(buf[:length]), nil
	default:
		return "", fmt.Errorf("unexpected RESP prefix: %q", line)
	}
}

func (r *RedisDeduplicator) execCommand(ctx context.Context, args ...string) (string, error) {
	conn, reader, err := r.dialAndAuth(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	if err := writeRESPCommand(conn, args...); err != nil {
		return "", err
	}
	return readRESPString(reader)
}

func (r *RedisDeduplicator) execArrayCommand(ctx context.Context, args ...string) ([]string, error) {
	conn, reader, err := r.dialAndAuth(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if err := writeRESPCommand(conn, args...); err != nil {
		return nil, err
	}

	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return nil, fmt.Errorf("empty RESP array response")
	}
	if line[0] == '-' {
		return nil, fmt.Errorf("redis error: %s", line[1:])
	}
	if line[0] != '*' {
		return nil, fmt.Errorf("expected RESP array '*', got %q", line)
	}

	count, err := strconv.Atoi(line[1:])
	if err != nil || count <= 0 {
		return nil, err
	}

	result := make([]string, 0, count)
	for i := 0; i < count; i++ {
		hdr, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(strings.TrimSuffix(hdr, "\n"), "\r")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("expected bulk string '$', got %q", hdr)
		}
		length, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		if length < 0 {
			continue
		}
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(reader, buf); err != nil {
			return nil, err
		}
		result = append(result, string(buf[:length]))
	}
	return result, nil
}
