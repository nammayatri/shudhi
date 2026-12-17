package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestKeyIndexExpiry(t *testing.T) {
	x := newKeyIndex()
	t0 := time.Unix(1_700_000_000, 0)

	if !x.add("item:1", ent(t0, 30)) {
		t.Error("first add should report an empty index, so the write sets the hash TTL")
	}
	if x.add("item:2", ent(t0, 3600)) {
		t.Error("second add should not report an empty index")
	}
	x.add("config:all", ent(t0, 0)) // no TTL: never expires

	if got := x.expired(t0.Add(30*time.Second + registryExpiryGrace)); len(got) != 0 {
		t.Errorf("nothing should be past TTL+grace yet, got %v", got)
	}
	got := x.expired(t0.Add(30*time.Second + registryExpiryGrace + time.Second))
	if len(got) != 1 || got[0] != "item:1" {
		t.Fatalf("only the 30s key should have expired, got %v", got)
	}
	got = x.expired(t0.Add(48 * time.Hour))
	sort.Strings(got)
	if len(got) != 2 || got[0] != "item:1" || got[1] != "item:2" {
		t.Errorf("a key without TTL must never expire, got %v", got)
	}
}

func TestKeyIndexReRegisterExtends(t *testing.T) {
	x := newKeyIndex()
	t0 := time.Unix(1_700_000_000, 0)
	x.add("item:1", ent(t0, 30))
	// the app caches the key again after it expired
	x.add("item:1", ent(t0.Add(5*time.Minute), 30))
	if got := x.expired(t0.Add(5*time.Minute + 30*time.Second)); len(got) != 0 {
		t.Errorf("a re-registered key must use its new expiry, got %v", got)
	}
}

func TestKeyIndexRemoveAndEmpty(t *testing.T) {
	x := newKeyIndex()
	now := time.Now()
	x.add("a", ent(now, 60))
	x.add("b", ent(now, 60))
	x.remove([]string{"a", "b", "missing"})
	if x.len() != 0 {
		t.Fatalf("index should be empty, has %d", x.len())
	}
	if !x.add("c", ent(now, 60)) {
		t.Error("add after the index emptied should report empty again (hash will be recreated)")
	}
}

func ent(at time.Time, ttl int) indexEntry { return indexEntry{at: at, ttl: ttl} }

func TestKeyIndexTakeAndPutBack(t *testing.T) {
	x := newKeyIndex()
	now := time.Now()
	for _, k := range []string{"alpha:1", "ALPHA:2", "beta:1", "gamma:alpha"} {
		x.add(k, ent(now, 60))
	}
	got := x.take("alpha")
	if len(got) != 3 || x.len() != 1 {
		t.Fatalf("infix take should be case-insensitive substring: took %d, left %d", len(got), x.len())
	}
	if none := x.take("missing"); len(none) != 0 {
		t.Errorf("no match should take nothing, got %v", none)
	}
	// a registration arriving while the clear was in flight must survive putBack
	x.add("alpha:1", ent(now.Add(time.Minute), 120))
	x.putBack(got)
	if x.len() != 4 {
		t.Fatalf("putBack should restore taken entries, have %d", x.len())
	}
	if e := x.take("alpha:1")["alpha:1"]; e.ttl != 120 {
		t.Errorf("putBack overwrote a newer registration: %+v", e)
	}
	if all := x.take(""); len(all) != 3 || x.len() != 0 {
		t.Errorf("empty infix should take everything, took %d left %d", len(all), x.len())
	}
}

func TestRegValueRoundTrip(t *testing.T) {
	at := time.Unix(1_700_000_000, 0).UTC()
	b, _ := json.Marshal(regValue{TTLInSeconds: 90, RegisteredAt: at.Format(time.RFC3339)})
	if string(b) != `{"ttlInSeconds":90,"registeredAt":"2023-11-14T22:13:20Z"}` {
		t.Errorf("null keySchema must be omitted, got %s", b)
	}
	got, ok := parseRegValue(string(b))
	if !ok || !got.at.Equal(at) || got.ttl != 90 || got.schema != nil {
		t.Errorf("round trip: %+v %v", got, ok)
	}
	if got.value() != string(b) {
		t.Errorf("value() must rewrite the stored field exactly: %s vs %s", got.value(), b)
	}
	// values written by older sidecars still parse
	if e, ok := parseRegValue(`{"keySchema":null,"registeredAt":"2023-11-14T22:13:20Z","ttlInSeconds":30}`); !ok || e.ttl != 30 || e.schema != nil {
		t.Error("legacy value should parse")
	}
	if _, ok := parseRegValue("garbage"); ok {
		t.Error("garbage should not parse")
	}
	schema := json.RawMessage(`{"type":"object"}`)
	b, _ = json.Marshal(regValue{KeySchema: &schema, RegisteredAt: "x"})
	if string(b) != `{"keySchema":{"type":"object"},"registeredAt":"x"}` {
		t.Errorf("non-null schema must be kept, got %s", b)
	}
}

// Runs against a real Redis when REDIS_TEST_URL is set, e.g.
//
//	REDIS_TEST_URL=127.0.0.1:6379 go test -run TestRegistryRedis -v
func TestRegistryRedis(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_URL")
	if addr == "" {
		t.Skip("REDIS_TEST_URL not set")
	}
	ctx := context.Background()
	newSidecar := func() *Sidecar {
		s := NewSidecar(Config{RedisURL: addr})
		s.AppInfo = AppInfo{ServiceName: "test-svc", PodName: fmt.Sprintf("pod-%d", os.Getpid())}
		s.ready.Store(true)
		return s
	}
	s := newSidecar()
	hash := s.keysKey()
	s.Redis.Del(ctx, hash)
	defer s.Redis.Del(ctx, hash)

	register := func(s *Sidecar, key string, ttl int) {
		body := fmt.Sprintf(`{"keyName":%q,"keySchema":null,"ttlInSeconds":%d}`, key, ttl)
		rec := httptest.NewRecorder()
		s.handleRegisterKey(rec, httptest.NewRequest("POST", "/api/registerKey", strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("registerKey %s: %d %s", key, rec.Code, rec.Body)
		}
	}

	register(s, "item:1", 1)
	if ttl := s.Redis.TTL(ctx, hash).Val(); ttl <= 0 || ttl > keysRegistryTTL {
		t.Fatalf("hash created without the registry TTL: %v", ttl)
	}
	for i := 2; i <= 1200; i++ {
		register(s, fmt.Sprintf("item:%d", i), 1)
	}
	register(s, "config:all", 0)
	register(s, "item:long", 3600)
	if v := s.Redis.HGet(ctx, hash, "item:5").Val(); strings.Contains(v, "keySchema") {
		t.Errorf("null keySchema stored: %s", v)
	}

	// a restarted sidecar rebuilds its index from the hash; a key registered
	// before the rebuild keeps its newer expiry
	s2 := newSidecar()
	s2.keyIndex.add("item:7", ent(time.Now(), 3600))
	if err := s2.loadKeyIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if s2.keyIndex.len() != 1202 {
		t.Fatalf("reloaded index has %d keys, want 1202", s2.keyIndex.len())
	}
	if got := s2.keyIndex.expired(time.Now().Add(2 * time.Minute)); contains(got, "item:7") {
		t.Error("rebuild overwrote a newer registration with the stored expiry")
	}
	s2.keyIndex.add("item:7", ent(time.Now(), 1)) // back to 1s so the prune below takes it

	// 1s entries are past TTL+grace two minutes later; batches of 500 cover all 1200
	s2.pruneExpired(ctx, time.Now().Add(2*time.Minute))
	left := s2.Redis.HKeys(ctx, hash).Val()
	sort.Strings(left)
	if len(left) != 2 || left[0] != "config:all" || left[1] != "item:long" {
		t.Errorf("after prune hash holds %v, want [config:all item:long]", left)
	}

	// a clear drops matching keys from both the hash and the index, working
	// from the index alone
	before := s2.Redis.HGet(ctx, hash, "item:long").Val()
	infix := "item:"
	snap := s2.deregisterKeys(ctx, &infix)
	if s2.keyIndex.len() != 1 || s2.Redis.HExists(ctx, hash, "item:long").Val() {
		t.Error("clear did not remove item:long from hash and index")
	}
	// a failed clear puts the field back byte-for-byte, with the hash TTL
	s2.restoreKeys(ctx, snap)
	if got := s2.Redis.HGet(ctx, hash, "item:long").Val(); got != before || s2.keyIndex.len() != 2 {
		t.Errorf("restore wrote %q (index %d), want %q", got, s2.keyIndex.len(), before)
	}
	if ttl := s2.Redis.TTL(ctx, hash).Val(); ttl <= 0 || ttl > keysRegistryTTL {
		t.Errorf("hash TTL after restore = %v", ttl)
	}

	// a clear-all deletes the hash, including fields the index never loaded
	s2.Redis.HSet(ctx, hash, "unindexed", `{"registeredAt":"2023-11-14T22:13:20Z"}`)
	s2.deregisterKeys(ctx, nil)
	if s2.Redis.Exists(ctx, hash).Val() != 0 || s2.keyIndex.len() != 0 {
		t.Error("clear-all should delete the whole hash and empty the index")
	}
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}
