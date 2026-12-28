package dedup

import (
	"context"
	"news-fetcher/internal/model"
	"sync"
	"time"
)

type simhashEntry struct {
	hash      uint64
	expiresAt time.Time
}

// InMemoryDeduplicator is a thread-safe in-memory implementation of Deduplicator
// supporting both exact SHA-256 keys and 64-bit SimHash near-duplicate detection with TTL.
type InMemoryDeduplicator struct {
	mu          sync.Mutex
	ttl         time.Duration
	maxDistance int
	exactKeys   map[string]time.Time
	simhashes   []simhashEntry
}

func NewInMemoryDeduplicator(ttl time.Duration) *InMemoryDeduplicator {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &InMemoryDeduplicator{
		ttl:         ttl,
		maxDistance: DefaultSimHashMaxHammingDistance,
		exactKeys:   make(map[string]time.Time),
	}
}

func (m *InMemoryDeduplicator) IsDuplicate(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	now := time.Now()

	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictExpiredLocked(now)

	if exp, exists := m.exactKeys[key]; exists && now.Before(exp) {
		return true, nil
	}
	m.exactKeys[key] = now.Add(m.ttl)
	return false, nil
}

func (m *InMemoryDeduplicator) CheckArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	now := time.Now()
	shaKey := ComputeSHA256Key(article.GetTitle(), article.GetUrl())
	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())

	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictExpiredLocked(now)

	if exp, exists := m.exactKeys[shaKey]; exists && now.Before(exp) {
		return true, "sha256", nil
	}

	if sim != 0 {
		for _, entry := range m.simhashes {
			if HammingDistance(sim, entry.hash) <= m.maxDistance {
				return true, "simhash", nil
			}
		}
	}

	return false, "", nil
}

func (m *InMemoryDeduplicator) MarkArticleSeen(ctx context.Context, article *model.Article) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	shaKey := ComputeSHA256Key(article.GetTitle(), article.GetUrl())
	sim := SimHash(article.GetTitle() + " " + article.GetDescription() + " " + article.GetContent())

	m.mu.Lock()
	defer m.mu.Unlock()

	m.evictExpiredLocked(now)
	m.exactKeys[shaKey] = now.Add(m.ttl)
	if sim != 0 {
		m.simhashes = append(m.simhashes, simhashEntry{
			hash:      sim,
			expiresAt: now.Add(m.ttl),
		})
	}
	return nil
}

func (m *InMemoryDeduplicator) IsArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error) {
	isDup, reason, err := m.CheckArticleDuplicate(ctx, article)
	if err != nil {
		return false, "", err
	}
	if isDup {
		// Record exact key so repeated identical polls hit O(1) exact lookup
		if reason == "simhash" {
			_ = m.MarkArticleSeen(ctx, article)
		}
		return true, reason, nil
	}
	if err := m.MarkArticleSeen(ctx, article); err != nil {
		return false, "", err
	}
	return false, "", nil
}

func (m *InMemoryDeduplicator) evictExpiredLocked(now time.Time) {
	for k, exp := range m.exactKeys {
		if !now.Before(exp) {
			delete(m.exactKeys, k)
		}
	}
	valid := m.simhashes[:0]
	for _, entry := range m.simhashes {
		if now.Before(entry.expiresAt) {
			valid = append(valid, entry)
		}
	}
	m.simhashes = valid
}
