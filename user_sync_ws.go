package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Lightweight upgrader tuned for thousands of concurrent low-bandwidth library events.
var syncWsUpgrader = websocket.Upgrader{
	ReadBufferSize:  512,
	WriteBufferSize: 2048,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type UserSyncClient struct {
	userKey   string
	sessionID string
	conn      *websocket.Conn
	send      chan []byte
}

// UserSyncHub maintains active foreground WebSocket channels exclusively for
// multi-device accounts (2+ sessions) and pushes merged library deltas directly
// from RAM without triggering extra MongoDB queries on receiving devices.
type UserSyncHub struct {
	mu      sync.RWMutex
	clients map[string]map[*UserSyncClient]bool
}

func NewUserSyncHub() *UserSyncHub {
	return &UserSyncHub{
		clients: make(map[string]map[*UserSyncClient]bool),
	}
}

func (h *UserSyncHub) register(c *UserSyncClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.clients[c.userKey]
	if set == nil {
		set = make(map[*UserSyncClient]bool)
		h.clients[c.userKey] = set
	}
	set[c] = true
}

func (h *UserSyncHub) unregister(c *UserSyncClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.clients[c.userKey]
	if set == nil {
		return
	}
	if set[c] {
		delete(set, c)
		close(c.send)
	}
	if len(set) == 0 {
		delete(h.clients, c.userKey)
	}
}

func (h *UserSyncHub) BroadcastLibraryUpdated(userKey, originSessionID string, lib UserLibraryDoc) {
	if userKey == "" {
		return
	}
	payload, err := json.Marshal(map[string]any{
		"type":            "library_updated",
		"updatedAtMs":     lib.UpdatedAtMs,
		"originSessionId": originSessionID,
		"library":         lib,
	})
	if err != nil {
		return
	}

	h.mu.RLock()
	set := h.clients[userKey]
	if len(set) == 0 {
		h.mu.RUnlock()
		return
	}
	targets := make([]*UserSyncClient, 0, len(set))
	for c := range set {
		if originSessionID != "" && c.sessionID == originSessionID {
			continue
		}
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	for _, c := range targets {
		select {
		case c.send <- payload:
		default:
			// Slow or dead socket; drop message cleanly (reconnect catches up).
		}
	}
}

func (h *UserSyncHub) BroadcastSessionRevoked(userKey, targetSessionID string, revokeAllOthers bool, callerSessionID string) {
	if userKey == "" {
		return
	}
	payload, err := json.Marshal(map[string]any{
		"type": "session_revoked",
	})
	if err != nil {
		return
	}

	h.mu.RLock()
	set := h.clients[userKey]
	if len(set) == 0 {
		h.mu.RUnlock()
		return
	}
	targets := make([]*UserSyncClient, 0, len(set))
	for c := range set {
		if revokeAllOthers {
			if callerSessionID == "" || c.sessionID != callerSessionID {
				targets = append(targets, c)
			}
		} else if targetSessionID != "" && c.sessionID == targetSessionID {
			targets = append(targets, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range targets {
		select {
		case c.send <- payload:
		default:
		}
	}
}

func (h *UserSyncHub) BroadcastSessionsChanged(userKey, excludeSessionID string) {
	if userKey == "" {
		return
	}
	payload, err := json.Marshal(map[string]any{
		"type": "sessions_changed",
	})
	if err != nil {
		return
	}

	h.mu.RLock()
	set := h.clients[userKey]
	if len(set) == 0 {
		h.mu.RUnlock()
		return
	}
	targets := make([]*UserSyncClient, 0, len(set))
	for c := range set {
		if excludeSessionID != "" && c.sessionID == excludeSessionID {
			continue
		}
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	for _, c := range targets {
		select {
		case c.send <- payload:
		default:
		}
	}
}

func (h *UserSyncHub) HandleWebSocket(w http.ResponseWriter, r *http.Request, s *AccountSyncService) {
	id, err := s.resolveAuth(r.Context(), r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	conn, err := syncWsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	client := &UserSyncClient{
		userKey:   id.UserKey,
		sessionID: id.SessionID,
		conn:      conn,
		send:      make(chan []byte, 8),
	}
	h.register(client)

	// Send lightweight welcome frame confirming connection
	if hello, err := json.Marshal(map[string]any{
		"type":      "connected",
		"sessionId": id.SessionID,
	}); err == nil {
		select {
		case client.send <- hello:
		default:
		}
	}

	go func() {
		ticker := time.NewTicker(wsPingPeriod)
		defer func() {
			ticker.Stop()
			_ = conn.Close()
		}()
		for {
			select {
			case msg, ok := <-client.send:
				_ = conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
				if !ok {
					_ = conn.WriteMessage(websocket.CloseMessage, []byte{})
					return
				}
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					return
				}
			case <-ticker.C:
				_ = conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			}
		}
	}()

	conn.SetReadLimit(2048)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
	h.unregister(client)
}
