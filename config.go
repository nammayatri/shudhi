package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	AppURL      string
	SidecarPort string
	RedisURL    string
	RedisDB     int
	PodIP       string
	InMemToken  string
}

func LoadConfig() Config {
	db, _ := strconv.Atoi(envOrDefault("REDIS_DB", "0"))
	return Config{
		AppURL:      envOrDefault("APP_URL", "http://localhost:8080"),
		SidecarPort: envOrDefault("SIDECAR_PORT", "8900"),
		RedisURL:    envOrDefault("REDIS_URL", "localhost:6379"),
		RedisDB:     db,
		PodIP:       envOrDefault("POD_IP", "127.0.0.1"),
		InMemToken:  os.Getenv("INMEM_TOKEN"),
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type AppInfo struct {
	ServiceName string `json:"serviceName"`
	PodName     string `json:"podName"`
}

type Sidecar struct {
	Config        Config
	Redis         *redis.Client
	AppInfo       AppInfo
	HTTP          *http.Client
	ProxyHTTP     *http.Client       // shorter timeout for sidecar-to-sidecar calls
	ready         atomic.Bool        // true once app info is fetched and registered
	connectCancel context.CancelFunc // cancels heartbeat/pubsub goroutines on reconnect
	reconnectCh   chan struct{}      // heartbeat signals here when it detects sustained failure
	keyIndex      *keyIndex          // expiry of each key in this pod's registry hash, for pruning
}

func NewSidecar(cfg Config) *Sidecar {
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisURL, DB: cfg.RedisDB})
	return &Sidecar{
		Config:    cfg,
		Redis:     rdb,
		HTTP:      &http.Client{Timeout: 5 * time.Second},
		ProxyHTTP: &http.Client{Timeout: 2 * time.Second},
		keyIndex:  newKeyIndex(),
	}
}

// WaitForApp retries fetching app info until it succeeds or ctx is cancelled.
// Once connected, registers in Redis and starts heartbeat + pubsub.
// If heartbeat detects sustained Redis failure, it resets and reconnects.
func (s *Sidecar) WaitForApp(ctx context.Context) {
	for {
		if err := s.tryConnect(ctx); err != nil {
			log.Printf("waiting for app: %v (retrying in 10s)", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
				continue
			}
		}

		// Block until heartbeat reports sustained failure
		<-s.reconnectCh
		if ctx.Err() != nil {
			return
		}

		// Connection lost — reset and reconnect
		log.Println("connection lost, will reconnect...")
		s.ready.Store(false)
		s.cancelConnect()
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Sidecar) tryConnect(ctx context.Context) error {
	if err := s.Redis.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: %w", err)
	}

	info, err := s.fetchAppInfo(ctx)
	if err != nil {
		return fmt.Errorf("app serverInfo: %w", err)
	}
	s.AppInfo = info
	log.Printf("connected to app: service=%s pod=%s", info.ServiceName, info.PodName)

	if err := s.Register(ctx); err != nil {
		return fmt.Errorf("register: %w", err)
	}
	if err := s.loadKeyIndex(ctx); err != nil {
		return fmt.Errorf("load key registry: %w", err)
	}

	connectCtx, cancel := context.WithCancel(ctx)
	s.connectCancel = cancel
	s.reconnectCh = make(chan struct{}, 1)

	s.ready.Store(true)
	// safeGo returns the wrapped func — it must be invoked, not just evaluated.
	go s.safeGo("heartbeat", func() {
		if err := s.Heartbeat(connectCtx); err != nil {
			log.Printf("heartbeat exited: %v", err)
			select {
			case s.reconnectCh <- struct{}{}:
			default:
			}
		}
	})()
	go s.safeGo("pubsub", func() { s.SubscribePubSub(connectCtx) })()
	// separate goroutine: a slow or retrying refresh must not stall pod-get
	go s.safeGo("refreshlog", func() { s.ConsumeRefreshLog(connectCtx) })()
	go s.safeGo("registryprune", func() { s.PruneRegistry(connectCtx) })()
	return nil
}

// safeGo wraps a function with panic recovery so goroutine crashes don't kill the process.
func (s *Sidecar) safeGo(name string, fn func()) func() {
	return func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("PANIC in %s goroutine (recovered): %v", name, r)
			}
		}()
		fn()
	}
}

func (s *Sidecar) IsReady() bool {
	return s.ready.Load()
}

func (s *Sidecar) cancelConnect() {
	if s.connectCancel != nil {
		s.connectCancel()
		s.connectCancel = nil
	}
}

func (s *Sidecar) fetchAppInfo(ctx context.Context) (AppInfo, error) {
	resp, err := s.doGet(ctx, s.Config.AppURL+"/internal/inMem/serverInfo")
	if err != nil {
		return AppInfo{}, err
	}
	defer drainClose(resp)
	var info AppInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return AppInfo{}, err
	}
	return info, nil
}

func (s *Sidecar) podKey() string {
	return fmt.Sprintf("inmem:pod:%s:%s", s.AppInfo.ServiceName, s.AppInfo.PodName)
}

func (s *Sidecar) keysKey() string {
	return fmt.Sprintf("inmem:keys:%s:%s", s.AppInfo.ServiceName, s.AppInfo.PodName)
}

func (s *Sidecar) sidecarURL() string {
	return fmt.Sprintf("http://%s:%s", s.Config.PodIP, s.Config.SidecarPort)
}

func (s *Sidecar) doPost(ctx context.Context, url, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if s.Config.InMemToken != "" {
		req.Header.Set("x-inmem-token", s.Config.InMemToken)
	}
	return s.HTTP.Do(req)
}

func (s *Sidecar) doGet(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if s.Config.InMemToken != "" {
		req.Header.Set("x-inmem-token", s.Config.InMemToken)
	}
	return s.HTTP.Do(req)
}

// drainClose drains and closes a response body to allow connection reuse.
func drainClose(resp *http.Response) {
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

func pubsubChannel(serviceName string) string {
	return fmt.Sprintf("inmem:%s", serviceName)
}

func podRequestChannel(serviceName, podName string) string {
	return fmt.Sprintf("inmem:req:%s:%s", serviceName, podName)
}
