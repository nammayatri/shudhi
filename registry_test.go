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

	if !x.add("item:1", 30, t0) {
		t.Error("first add should report an empty index, so the write sets the hash TTL")
	}
	if x.add("item:2", 3600, t0) {
		t.Error("second add should not report an empty index")
	}
	x.add("config:all", 0, t0) // no TTL: never expires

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
	x.add("item:1", 30, t0)
	// the app caches the key again after it expired
	x.add("item:1", 30, t0.Add(5*time.Minute))
	if got := x.expired(t0.Add(5*time.Minute + 30*time.Second)); len(got) != 0 {
		t.Errorf("a re-registered key must use its new expiry, got %v", got)
	}
}

func TestKeyIndexRemoveAndEmpty(t *testing.T) {
	x := newKeyIndex()
	now := time.Now()
	x.add("a", 60, now)
	x.add("b", 60, now)
	x.remove([]string{"a", "b", "missing"})
	if x.len() != 0 {
		t.Fatalf("index should be empty, has %d", x.len())
	}
	if !x.add("c", 60, now) {
		t.Error("add after the index emptied should report empty again (hash will be recreated)")
	}
}

func TestRegValueRoundTrip(t *testing.T) {
	at := time.Unix(1_700_000_000, 0).UTC()
	b, _ := json.Marshal(regValue{TTLInSeconds: 90, RegisteredAt: at.Format(time.RFC3339)})
	if string(b) != `{"ttlInSeconds":90,"registeredAt":"2023-11-14T22:13:20Z"}` {
		t.Errorf("null keySchema must be omitted, got %s", b)
	}
	got, ttl, ok := parseRegValue(string(b))
	if !ok || !got.Equal(at) || ttl != 90 {
		t.Errorf("round trip: %v %d %v", got, ttl, ok)
	}
	// values written by older sidecars still parse
	if _, ttl, ok := parseRegValue(`{"keySchema":null,"registeredAt":"2023-11-14T22:13:20Z","ttlInSeconds":30}`); !ok || ttl != 30 {
		t.Error("legacy value should parse")
	}
	if _, _, ok := parseRegValue("garbage"); ok {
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
	s2.keyIndex.add("item:7", 3600, time.Now())
	if err := s2.loadKeyIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if s2.keyIndex.len() != 1202 {
		t.Fatalf("reloaded index has %d keys, want 1202", s2.keyIndex.len())
	}
	if got := s2.keyIndex.expired(time.Now().Add(2 * time.Minute)); contains(got, "item:7") {
		t.Error("rebuild overwrote a newer registration with the stored expiry")
	}
	s2.keyIndex.add("item:7", 1, time.Now()) // back to 1s so the prune below takes it

	// 1s entries are past TTL+grace two minutes later; batches of 500 cover all 1200
	s2.pruneExpired(ctx, time.Now().Add(2*time.Minute))
	left := s2.Redis.HKeys(ctx, hash).Val()
	sort.Strings(left)
	if len(left) != 2 || left[0] != "config:all" || left[1] != "item:long" {
		t.Errorf("after prune hash holds %v, want [config:all item:long]", left)
	}

	// a dashboard clear drops matching keys from both the hash and the index
	infix := "item:"
	s2.deregisterKeys(ctx, &infix)
	if s2.keyIndex.len() != 1 || s2.Redis.HExists(ctx, hash, "item:long").Val() {
		t.Error("clear did not remove item:long from hash and index")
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
