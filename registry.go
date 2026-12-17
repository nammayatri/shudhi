package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// The registry lists the keys an app has cached, so the dashboard can show
// them. Each registered key is one field in the pod's hash. Fields used to stay
// until a dashboard clear, so keys with short TTLs piled up for the life of the
// pod and a dead pod's hash lingered for days. Now each field is dropped once
// the cache entry it describes has expired, and the hash lives only as long as
// the pod keeps heartbeating.
const (
	// how long a pod's registry hash outlives its last heartbeat; the heartbeat
	// renews it every 30s, so this is how long a dead pod's hash lingers
	keysRegistryTTL = 15 * time.Minute
	// how often expired fields are removed from the hash
	registryPruneInterval = time.Minute
	// how long a field outlives its cache entry's TTL before it is removed
	registryExpiryGrace = time.Minute
	// fields per HDEL / HSCAN call
	registryBatch = 500
)

// keyIndex mirrors this pod's registry hash in memory: key name → what was
// stored for it. Pruning and clears work from this index, so neither has to
// read the hash back from Redis; it holds enough to rewrite a field exactly if
// a clear has to be undone.
type keyIndex struct {
	mu      sync.Mutex
	entries map[string]indexEntry
}

type indexEntry struct {
	at     time.Time        // registeredAt
	ttl    int              // ttlInSeconds; 0 = no TTL, never expires
	schema *json.RawMessage // nil unless the app sent one
}

func (e indexEntry) expiresAt() time.Time { return expiryOf(e.at, e.ttl) }

func (e indexEntry) value() string {
	b, _ := json.Marshal(regValue{KeySchema: e.schema, TTLInSeconds: e.ttl, RegisteredAt: e.at.UTC().Format(time.RFC3339)})
	return string(b)
}

func newKeyIndex() *keyIndex {
	return &keyIndex{entries: map[string]indexEntry{}}
}

// add records a registration and reports whether the index was empty, which
// means the write is about to create the hash and must also give it a TTL.
func (x *keyIndex) add(key string, e indexEntry) (wasEmpty bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	wasEmpty = len(x.entries) == 0
	x.entries[key] = e
	return wasEmpty
}

// addIfAbsent records an entry read back from Redis; anything already in the
// index came from a registration made since start, which is newer.
func (x *keyIndex) addIfAbsent(key string, e indexEntry) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.entries[key]; ok {
		return false
	}
	x.entries[key] = e
	return true
}

func (x *keyIndex) remove(keys []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, k := range keys {
		delete(x.entries, k)
	}
}

// take removes and returns the entries a clear covers: those whose name
// contains infix (case-insensitive), or all of them for an empty infix.
func (x *keyIndex) take(infix string) map[string]indexEntry {
	x.mu.Lock()
	defer x.mu.Unlock()
	if infix == "" {
		out := x.entries
		x.entries = map[string]indexEntry{}
		return out
	}
	lower := strings.ToLower(infix)
	out := map[string]indexEntry{}
	for k, e := range x.entries {
		if strings.Contains(strings.ToLower(k), lower) {
			out[k] = e
			delete(x.entries, k)
		}
	}
	return out
}

// putBack restores entries taken for a clear that didn't land, without
// overwriting registrations that arrived in the meantime.
func (x *keyIndex) putBack(entries map[string]indexEntry) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for k, e := range entries {
		if _, ok := x.entries[k]; !ok {
			x.entries[k] = e
		}
	}
}

// expired returns the keys whose cache entries ended more than the grace ago.
func (x *keyIndex) expired(now time.Time) []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	var out []string
	for k, e := range x.entries {
		if exp := e.expiresAt(); !exp.IsZero() && now.Sub(exp) > registryExpiryGrace {
			out = append(out, k)
		}
	}
	return out
}

func (x *keyIndex) len() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.entries)
}

func expiryOf(registeredAt time.Time, ttl int) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return registeredAt.Add(time.Duration(ttl) * time.Second)
}

// regValue is the stored metadata for one key.
type regValue struct {
	KeySchema    *json.RawMessage `json:"keySchema,omitempty"` // omitted when the app sends none
	TTLInSeconds int              `json:"ttlInSeconds,omitempty"`
	RegisteredAt string           `json:"registeredAt"`
}

// parseRegValue reads a stored value back, for rebuilding the index.
func parseRegValue(raw string) (indexEntry, bool) {
	var v regValue
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return indexEntry{}, false
	}
	t, err := time.Parse(time.RFC3339, v.RegisteredAt)
	if err != nil {
		return indexEntry{}, false
	}
	if v.KeySchema != nil && string(*v.KeySchema) == "null" {
		v.KeySchema = nil
	}
	return indexEntry{at: t, ttl: v.TTLInSeconds, schema: v.KeySchema}, true
}

// --- registerKey: app registers a cached key ---

type RegisterKeyReq struct {
	KeyName      string           `json:"keyName"`
	KeySchema    *json.RawMessage `json:"keySchema"`
	TTLInSeconds int              `json:"ttlInSeconds,omitempty"`
}

func (s *Sidecar) handleRegisterKey(w http.ResponseWriter, r *http.Request) {
	if !s.IsReady() {
		// accept silently — don't break the app, keys will re-register later
		w.WriteHeader(http.StatusAccepted)
		return
	}

	var req RegisterKeyReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	e := indexEntry{at: time.Now().Truncate(time.Second), ttl: req.TTLInSeconds}
	if req.KeySchema != nil && string(*req.KeySchema) != "null" {
		e.schema = req.KeySchema
	}
	val := e.value()

	ctx := r.Context()
	key := s.keysKey()
	var err error
	if s.keyIndex.add(req.KeyName, e) {
		// this write creates the hash: give it a TTL now, in case the pod dies
		// before its next heartbeat renews it
		pipe := s.Redis.Pipeline()
		pipe.HSet(ctx, key, req.KeyName, val)
		pipe.Expire(ctx, key, keysRegistryTTL)
		_, err = pipe.Exec(ctx)
	} else {
		err = s.Redis.HSet(ctx, key, req.KeyName, val).Err()
	}
	if err != nil {
		s.keyIndex.remove([]string{req.KeyName})
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// loadKeyIndex rebuilds the index from this pod's hash. Only a restarted
// sidecar in a still-running pod finds anything here; without this, fields it
// wrote before the restart would never be pruned. Entries already in the index
// win: they come from registrations made since this sidecar started, which are
// newer than anything stored.
func (s *Sidecar) loadKeyIndex(ctx context.Context) error {
	var cursor uint64
	loaded := 0
	for {
		kv, next, err := s.Redis.HScan(ctx, s.keysKey(), cursor, "", registryBatch).Result()
		if err != nil {
			return err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			e, ok := parseRegValue(kv[i+1])
			if !ok {
				e = indexEntry{} // unreadable: keep it listed, like a key without TTL
			}
			if s.keyIndex.addIfAbsent(kv[i], e) {
				loaded++
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if loaded > 0 {
		log.Printf("key registry: resumed %d registered keys from %s", loaded, s.keysKey())
	}
	return nil
}

// PruneRegistry removes keys whose cache entries have expired, so the hash
// holds roughly what the app is caching right now rather than everything it
// has ever cached.
//
// It runs off the connect path: rebuilding the index only matters for pruning,
// so a slow or failing HSCAN must never hold up clears or gets. Until the
// rebuild succeeds, pruning still covers everything registered since start.
func (s *Sidecar) PruneRegistry(ctx context.Context) {
	loaded := s.tryLoadKeyIndex(ctx)
	ticker := time.NewTicker(registryPruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !loaded {
				loaded = s.tryLoadKeyIndex(ctx)
			}
			s.pruneExpired(ctx, time.Now())
		}
	}
}

func (s *Sidecar) tryLoadKeyIndex(ctx context.Context) bool {
	if err := s.loadKeyIndex(ctx); err != nil {
		if ctx.Err() == nil {
			log.Printf("key registry: rebuilding index from %s failed (retrying next prune): %v", s.keysKey(), err)
		}
		return false
	}
	return true
}

func (s *Sidecar) pruneExpired(ctx context.Context, now time.Time) {
	expired := s.keyIndex.expired(now)
	for start := 0; start < len(expired); start += registryBatch {
		end := min(start+registryBatch, len(expired))
		batch := expired[start:end]
		if err := s.Redis.HDel(ctx, s.keysKey(), batch...).Err(); err != nil {
			log.Printf("key registry: pruning %d expired keys failed: %v", len(batch), err)
			return // keep them in the index; the next tick retries
		}
		s.keyIndex.remove(batch)
	}
}
