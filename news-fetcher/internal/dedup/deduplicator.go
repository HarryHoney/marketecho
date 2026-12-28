package dedup

import (
	"context"
	"news-fetcher/internal/model"
)

// DefaultSimHashMaxHammingDistance is the maximum bit difference (out of 64 bits)
// for two article SimHash fingerprints to be considered near-duplicates.
const DefaultSimHashMaxHammingDistance = 3

// Deduplicator defines the L1 ingestion deduplication port.
type Deduplicator interface {
	// IsDuplicate checks and records a single exact key (e.g., SHA-256 hash).
	IsDuplicate(ctx context.Context, key string) (bool, error)

	// IsArticleDuplicate runs the hybrid L1 check and records the article as seen.
	// Returns (isDup, reason, error) where reason is "sha256", "simhash", or "".
	IsArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error)

	// CheckArticleDuplicate runs the hybrid L1 check WITHOUT marking the article as seen.
	// Call MarkArticleSeen only after the broker confirms the publish.
	CheckArticleDuplicate(ctx context.Context, article *model.Article) (bool, string, error)

	// MarkArticleSeen records the article's SHA-256 key and SimHash fingerprint with TTL.
	MarkArticleSeen(ctx context.Context, article *model.Article) error
}
