package contract

import (
	"hash/fnv"
	"slices"
	"unicode/utf16"
)

// The bounds of the bucket count. The largest is that of the SMALLINT column that stores a bucket.
const (
	DefaultBucketCount = 256
	MaxBucketCount     = 32767
)

// bucketOf is stored with every row for the life of the data, so it can never change. The hash is reduced as
// a signed number: the unsigned remainder is the same for a power of two and another bucket for any other
// count.
func bucketOf(aggregateID string, bucketCount int) int {
	bucket := int64(hashOf(aggregateID)) % int64(bucketCount)
	if bucket < 0 {
		bucket += int64(bucketCount)
	}
	return int(bucket)
}

func hashOf(aggregateID string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(aggregateID)) // documented never to fail
	return h.Sum64()
}

func distinctBuckets(messages []Message, bucketCount int) []int {
	buckets := make([]int, 0, len(messages))
	for _, m := range messages {
		buckets = append(buckets, bucketOf(m.AggregateID, bucketCount))
	}
	slices.Sort(buckets)
	return slices.Compact(buckets)
}

// lockOrder returns, for each aggregate to lock, the index of the first message that asks for it, in the
// order the locks are taken. Every writer must use the same order or two of them deadlock, and the contract's
// is that of UTF-16 code units, which differs from Go's byte order above U+FFFF.
func lockOrder(messages []Message) []int {
	type lock struct {
		key   []uint16
		index int
	}
	var locks []lock
	seen := map[string]bool{}
	for i, m := range messages {
		if m.LockedWrite && !seen[m.AggregateID] {
			seen[m.AggregateID] = true
			locks = append(locks, lock{utf16.Encode([]rune(m.AggregateID)), i})
		}
	}
	slices.SortFunc(locks, func(a, b lock) int { return slices.Compare(a.key, b.key) })

	order := make([]int, len(locks))
	for i, l := range locks {
		order[i] = l.index
	}
	return order
}
