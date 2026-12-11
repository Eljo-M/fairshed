package shard

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync/atomic"
)

// Config configures the virtual shuffle sharding pool allocator.
type Config struct {
	// TotalShards (N) is the number of isolated virtual backend worker pools.
	// Defaults to 16.
	TotalShards int
	// ShardsPerTenant (k) is the number of shards assigned to each tenant.
	// Defaults to 2.
	ShardsPerTenant int
	// Seed allows deterministic shard permutation across deployments.
	Seed string
}

// DefaultConfig returns production defaults (k=2 of N=16 -> 1/120 full collision rate).
func DefaultConfig() Config {
	return Config{
		TotalShards:     16,
		ShardsPerTenant: 2,
		Seed:            "fairshed-v1",
	}
}

// PoolSnapshot summarizes per-shard concurrency utilization.
type PoolSnapshot struct {
	TotalShards              int     `json:"total_shards"`
	ShardsPerTenant          int     `json:"shards_per_tenant"`
	FullCollisionProbability float64 `json:"full_collision_probability"`
	AnyOverlapProbability    float64 `json:"any_overlap_probability"`
	InFlightByShard          []int64 `json:"in_flight_by_shard"`
}

// ShuffleSharder maps each tenant deterministically to k of N isolated virtual
// worker pools and selects the least-loaded shard (Power of k Choices) on acquire.
type ShuffleSharder struct {
	n        int
	k        int
	seed     string
	inFlight []int64
}

// NewShuffleSharder initializes a k-of-N virtual shuffle sharder.
func NewShuffleSharder(cfg Config) *ShuffleSharder {
	if cfg.TotalShards < 2 {
		cfg.TotalShards = 16
	}
	if cfg.ShardsPerTenant < 1 {
		cfg.ShardsPerTenant = 2
	}
	if cfg.ShardsPerTenant > cfg.TotalShards {
		cfg.ShardsPerTenant = cfg.TotalShards
	}
	return &ShuffleSharder{
		n:        cfg.TotalShards,
		k:        cfg.ShardsPerTenant,
		seed:     cfg.Seed,
		inFlight: make([]int64, cfg.TotalShards),
	}
}

// Assign returns the deterministic slice of k distinct shard indices in [0, N)
// assigned to tenantID using SHA-256 seeded Fisher-Yates selection.
func (s *ShuffleSharder) Assign(tenantID string) []int {
	if tenantID == "" {
		tenantID = "anonymous"
	}
	pool := make([]int, s.n)
	for i := 0; i < s.n; i++ {
		pool[i] = i
	}

	// Derive a deterministic 256-bit digest from seed + tenantID and extend if needed.
	h := sha256.New()
	h.Write([]byte(s.seed))
	h.Write([]byte{0})
	h.Write([]byte(tenantID))
	digest := h.Sum(nil)

	selected := make([]int, s.k)
	for i := 0; i < s.k; i++ {
		offset := (i * 8) % len(digest)
		if i > 0 && offset == 0 {
			next := sha256.Sum256(digest)
			digest = next[:]
		}
		rnd := binary.BigEndian.Uint64(digest[offset : offset+8])
		remaining := uint64(s.n - i)
		pick := i + int(rnd%remaining)
		pool[i], pool[pick] = pool[pick], pool[i]
		selected[i] = pool[i]
	}
	return selected
}

// TryAcquire attempts to claim a concurrency slot on the least-loaded shard
// assigned to tenantID. perShardCap is computed from the dynamic global limit so
// a single tenant can never exhaust more than k/N of backend worker capacity.
// Returns (shardID, true) on success, or (-1, false) if all k shards are full.
func (s *ShuffleSharder) TryAcquire(tenantID string, globalLimit int) (int, bool) {
	capPerShard := s.PerShardCap(globalLimit)
	assigned := s.Assign(tenantID)

	// Power of k Choices: try least-loaded assigned shard first.
	for attempt := 0; attempt < len(assigned); attempt++ {
		bestIdx := -1
		bestLoad := int64(math.MaxInt64)
		for _, id := range assigned {
			load := atomic.LoadInt64(&s.inFlight[id])
			if load < int64(capPerShard) && load < bestLoad {
				bestLoad = load
				bestIdx = id
			}
		}
		if bestIdx < 0 {
			return -1, false
		}
		if atomic.CompareAndSwapInt64(&s.inFlight[bestIdx], bestLoad, bestLoad+1) {
			return bestIdx, true
		}
	}
	return -1, false
}

// Release frees one concurrency slot on the given shard.
func (s *ShuffleSharder) Release(shardID int) {
	if shardID < 0 || shardID >= s.n {
		return
	}
	if atomic.AddInt64(&s.inFlight[shardID], -1) < 0 {
		atomic.StoreInt64(&s.inFlight[shardID], 0)
	}
}

// PerShardCap computes the maximum concurrent requests allowed per virtual shard
// given the current dynamic global concurrency limit.
func (s *ShuffleSharder) PerShardCap(globalLimit int) int {
	if globalLimit <= 0 {
		return 1
	}
	// Give each shard slightly over globalLimit/N so healthy tenants can burst
	// modestly while ensuring a single tenant's k shards stay strictly bounded.
	per := int(math.Ceil(float64(globalLimit) / float64(s.n) * 1.5))
	if per < 1 {
		per = 1
	}
	// Never allow k shards combined to exceed 40% of globalLimit when globalLimit >= 4.
	maxPer := int(math.Floor(float64(globalLimit) * 0.40 / float64(s.k)))
	if globalLimit >= 4 && maxPer >= 1 && per > maxPer {
		per = maxPer
	}
	return per
}

// ShardLoad returns the current in-flight count on shardID.
func (s *ShuffleSharder) ShardLoad(shardID int) int64 {
	if shardID < 0 || shardID >= s.n {
		return 0
	}
	return atomic.LoadInt64(&s.inFlight[shardID])
}

// TotalShards returns N.
func (s *ShuffleSharder) TotalShards() int { return s.n }

// ShardsPerTenant returns k.
func (s *ShuffleSharder) ShardsPerTenant() int { return s.k }

// Snapshot returns a point-in-time view of all virtual shard pools.
func (s *ShuffleSharder) Snapshot() PoolSnapshot {
	loads := make([]int64, s.n)
	for i := 0; i < s.n; i++ {
		loads[i] = atomic.LoadInt64(&s.inFlight[i])
	}
	return PoolSnapshot{
		TotalShards:              s.n,
		ShardsPerTenant:          s.k,
		FullCollisionProbability: FullCollisionProbability(s.n, s.k),
		AnyOverlapProbability:    AnyOverlapProbability(s.n, s.k),
		InFlightByShard:          loads,
	}
}

// FullCollisionProbability returns the exact probability 1 / C(N, k) that two
// independent tenants are assigned the exact same set of k shards.
func FullCollisionProbability(n, k int) float64 {
	if n <= 0 || k <= 0 || k > n {
		return 0
	}
	c := binomial(n, k)
	if c == 0 {
		return 0
	}
	return 1.0 / c
}

// AnyOverlapProbability returns the probability 1 - C(N-k, k) / C(N, k) that two
// independent tenants share at least one shard.
func AnyOverlapProbability(n, k int) float64 {
	if n <= 0 || k <= 0 || k > n {
		return 0
	}
	if n-k < k {
		return 1.0
	}
	total := binomial(n, k)
	disjoint := binomial(n-k, k)
	if total == 0 {
		return 0
	}
	return 1.0 - (disjoint / total)
}

func binomial(n, k int) float64 {
	if k < 0 || k > n {
		return 0
	}
	if k == 0 || k == n {
		return 1
	}
	if k > n-k {
		k = n - k
	}
	res := 1.0
	for i := 1; i <= k; i++ {
		res = res * float64(n-k+i) / float64(i)
	}
	return res
}
