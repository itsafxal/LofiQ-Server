package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type rateBucket struct {
	mu      sync.Mutex
	buckets map[string][]int64
}

func newRateLimiter() *rateBucket {
	return &rateBucket{buckets: make(map[string][]int64)}
}

func (rb *rateBucket) allow(ip string, maxHits int, windowMs int64) bool {
	now := time.Now().UnixMilli()
	rb.mu.Lock()
	defer rb.mu.Unlock()

	hits := rb.buckets[ip]
	kept := hits[:0]
	for _, ts := range hits {
		if now-ts <= windowMs {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= maxHits {
		rb.buckets[ip] = kept
		return false
	}
	rb.buckets[ip] = append(kept, now)
	return true
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func main() {
	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}
	mongoURI := strings.TrimSpace(os.Getenv("MONGODB_URI"))
	mongoDB := strings.TrimSpace(os.Getenv("MONGODB_DB"))
	appKey := strings.TrimSpace(os.Getenv("APP_SHARED_KEY"))
	corsEnv := strings.TrimSpace(os.Getenv("CORS_ALLOWED_ORIGINS"))

	allowedOrigins := make(map[string]bool)
	if corsEnv != "" {
		for _, o := range strings.Split(corsEnv, ",") {
			trimmed := strings.TrimSpace(o)
			if trimmed != "" {
				allowedOrigins[trimmed] = true
			}
		}
	}

	initCtx, cancelInit := context.WithTimeout(context.Background(), 12*time.Second)
	store, err := NewRoomStore(initCtx, mongoURI, mongoDB)
	cancelInit()
	if err != nil {
		log.Fatalf("[SERVER] Failed to initialize MongoDB store: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		store.Close(ctx)
	}()

	hub := NewRoomHub(store)
	limiter := newRateLimiter()

	upgrader := websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin: func(r *http.Request) bool {
			if len(allowedOrigins) == 0 {
				return true
			}
			origin := r.Header.Get("Origin")
			return origin == "" || allowedOrigins[origin]
		},
	}

	requireAppKey := func(r *http.Request) bool {
		if appKey == "" {
			return true
		}
		got := r.Header.Get("X-App-Key")
		if got == "" {
			got = r.URL.Query().Get("appKey")
		}
		return subtle.ConstantTimeCompare([]byte(got), []byte(appKey)) == 1
	}

	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		rooms, conns := hub.Metrics()
		writeJSON(w, http.StatusOK, map[string]any{
			"service":        "LofiQ Listen Together",
			"ok":             true,
			"activeRooms":    rooms,
			"connections":    conns,
			"mongoConnected": store.IsMongoConnected(),
		})
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		rooms, conns := hub.Metrics()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":             true,
			"activeRooms":    rooms,
			"connections":    conns,
			"mongoConnected": store.IsMongoConnected(),
		})
	})

	mux.HandleFunc("/api/rooms", func(w http.ResponseWriter, r *http.Request) {
		if !requireAppKey(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !limiter.allow(clientIP(r), 12, 30_000) {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
		var req CreateRoomRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
		res, err := hub.CreateRoom(r.Context(), req)
		if err != nil {
			http.Error(w, "failed to create room", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusCreated, res)
	})

	mux.HandleFunc("/api/rooms/", func(w http.ResponseWriter, r *http.Request) {
		if !requireAppKey(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !limiter.allow(clientIP(r), 20, 30_000) {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		code := strings.TrimPrefix(r.URL.Path, "/api/rooms/")
		code = strings.TrimSuffix(code, "/")
		res := hub.LookupRoom(r.Context(), code)
		status := http.StatusOK
		if !res.Exists {
			status = http.StatusNotFound
		} else if !res.Active {
			status = http.StatusGone
		}
		writeJSON(w, status, res)
	})

	mux.HandleFunc("/ws/rooms/", func(w http.ResponseWriter, r *http.Request) {
		if !requireAppKey(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		code := strings.TrimPrefix(r.URL.Path, "/ws/rooms/")
		code = strings.TrimSuffix(code, "/")
		hub.HandleWebSocket(w, r, code, &upgrader)
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[SERVER] LofiQ Listen Together Go+MongoDB server listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[SERVER] Listen error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	_ = srv.Shutdown(shutdownCtx)
	log.Println("[SERVER] Shutdown complete")
}
