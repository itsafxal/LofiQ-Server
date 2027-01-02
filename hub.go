package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"math/big"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	roomCodeAlphabet = "0123456789"
	roomTTL          = 12 * time.Hour
	wsWriteWait      = 8 * time.Second
	wsPongWait       = 55 * time.Second
	wsPingPeriod     = 22 * time.Second
	maxReactions     = 15
)

var (
	roomCodeRegex = regexp.MustCompile(`^LOFIQ-[0-9]{4}$`)
	allowedEmojis = map[string]bool{
		"🔥": true,
		"❤️": true,
		"🎵": true,
		"👏": true,
		"🎉": true,
		"😍": true,
		"✨": true,
	}
)

func NormalizeRoomCode(input string) string {
	clean := strings.ToUpper(strings.TrimSpace(input))
	clean = strings.ReplaceAll(clean, " ", "")
	clean = strings.ReplaceAll(clean, "#", "")
	clean = strings.ReplaceAll(clean, "-", "")
	clean = strings.TrimPrefix(clean, "LOFIQ")
	if len(clean) != 4 {
		return ""
	}
	normalized := "LOFIQ-" + clean
	if !roomCodeRegex.MatchString(normalized) {
		return ""
	}
	return normalized
}

func generateRoomCode() (string, error) {
	chars := make([]byte, 4)
	maxIdx := big.NewInt(int64(len(roomCodeAlphabet)))
	for i := range chars {
		n, err := rand.Int(rand.Reader, maxIdx)
		if err != nil {
			return "", err
		}
		chars[i] = roomCodeAlphabet[n.Int64()]
	}
	return "LOFIQ-" + string(chars), nil
}

func generateRandomHex(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

type clientConn struct {
	participantID string
	isHost        bool
	ws            *websocket.Conn
	send          chan []byte
	stopOnce      sync.Once
	stopCh        chan struct{}
}

func (c *clientConn) closeSignal() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
}

type activeRoom struct {
	mu              sync.RWMutex
	state           RoomState
	clients         map[*clientConn]bool
	lastSavedID     string
	idleDeleteTimer *time.Timer
}

type RoomHub struct {
	mu    sync.RWMutex
	rooms map[string]*activeRoom
	store *RoomStore
}

func NewRoomHub(store *RoomStore) *RoomHub {
	return &RoomHub{
		rooms: make(map[string]*activeRoom),
		store: store,
	}
}

func (h *RoomHub) Metrics() (activeRooms int, totalConns int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, r := range h.rooms {
		r.mu.RLock()
		if r.state.Active {
			activeRooms++
			totalConns += len(r.clients)
		}
		r.mu.RUnlock()
	}
	return activeRooms, totalConns
}

func (h *RoomHub) CreateRoom(ctx context.Context, req CreateRoomRequest) (*CreateRoomResponse, error) {
	var roomCode string
	for attempt := 0; attempt < 25; attempt++ {
		candidate, err := generateRoomCode()
		if err != nil {
			return nil, err
		}
		h.mu.RLock()
		existing, inMem := h.rooms[candidate]
		inUse := inMem && existing.state.Active
		h.mu.RUnlock()
		if !inUse {
			if stored, _ := h.store.GetRoom(ctx, candidate); stored == nil || !stored.Active {
				roomCode = candidate
				break
			}
		}
	}
	if roomCode == "" {
		candidate, err := generateRoomCode()
		if err != nil {
			return nil, err
		}
		roomCode = candidate
	}
	hostToken, err := generateRandomHex(24)
	if err != nil {
		return nil, err
	}

	roomName := strings.TrimSpace(req.RoomName)
	if roomName == "" {
		roomName = "My Music Lounge"
	}
	if len(roomName) > 80 {
		roomName = roomName[:80]
	}

	hostName := strings.TrimSpace(req.HostName)
	if hostName == "" {
		hostName = "Live Host"
	}
	if len(hostName) > 40 {
		hostName = hostName[:40]
	}

	providerID := strings.TrimSpace(req.SongProviderID)
	if providerID == "" {
		providerID = "youtube"
	}

	now := time.Now()
	nowMs := now.UnixMilli()
	expiresAt := now.Add(roomTTL)

	state := RoomState{
		RoomCode:            roomCode,
		RoomName:            roomName,
		HostID:              req.HostID,
		HostTokenHash:       hashToken(hostToken),
		HostName:            hostName,
		Active:              true,
		ListenerCount:       1,
		SongID:              req.SongID,
		SongTitle:           req.SongTitle,
		SongArtist:          req.SongArtist,
		SongAlbum:           req.SongAlbum,
		SongArtworkUrl:      req.SongArtworkUrl,
		SongDurationSeconds: req.SongDurationSeconds,
		SongProviderID:      providerID,
		IsPlaying:           req.IsPlaying,
		PositionMs:          req.PositionMs,
		CreatedAtMs:         nowMs,
		ExpiresAtMs:         expiresAt.UnixMilli(),
		ExpiresAt:           expiresAt,
		LastUpdatedMs:       nowMs,
		RecentReactions:     []SyncReaction{},
	}

	if err := h.store.SaveRoom(ctx, &state); err != nil {
		return nil, err
	}

	h.mu.Lock()
	h.rooms[roomCode] = &activeRoom{
		state:       state,
		clients:     make(map[*clientConn]bool),
		lastSavedID: state.SongID,
	}
	h.mu.Unlock()

	return &CreateRoomResponse{
		RoomCode:  roomCode,
		HostToken: hostToken,
		WsPath:    "/ws/rooms/" + roomCode,
		Room:      state,
	}, nil
}

func (h *RoomHub) getOrLoadRoom(ctx context.Context, roomCode string) (*activeRoom, error) {
	h.mu.RLock()
	ar, ok := h.rooms[roomCode]
	h.mu.RUnlock()
	if ok {
		return ar, nil
	}

	dbRoom, err := h.store.GetRoom(ctx, roomCode)
	if err != nil || dbRoom == nil {
		return nil, err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, exists := h.rooms[roomCode]; exists {
		return existing, nil
	}
	ar = &activeRoom{
		state:       *dbRoom,
		clients:     make(map[*clientConn]bool),
		lastSavedID: dbRoom.SongID,
	}
	h.rooms[roomCode] = ar
	return ar, nil
}

func (h *RoomHub) LookupRoom(ctx context.Context, roomCode string) LookupRoomResponse {
	cleanCode := NormalizeRoomCode(roomCode)
	if cleanCode == "" {
		return LookupRoomResponse{Exists: false, Reason: "Invalid room code"}
	}
	ar, err := h.getOrLoadRoom(ctx, cleanCode)
	if err != nil {
		return LookupRoomResponse{Exists: false, Reason: "Server lookup error"}
	}
	if ar == nil {
		return LookupRoomResponse{Exists: false, RoomCode: cleanCode, Reason: "Room not found"}
	}

	ar.mu.RLock()
	defer ar.mu.RUnlock()
	nowMs := time.Now().UnixMilli()
	if ar.state.ExpiresAtMs > 0 && nowMs > ar.state.ExpiresAtMs {
		return LookupRoomResponse{Exists: true, Active: false, RoomCode: cleanCode, Reason: "Room session has expired"}
	}
	if !ar.state.Active {
		return LookupRoomResponse{Exists: true, Active: false, RoomCode: cleanCode, Reason: "Room is inactive"}
	}

	return LookupRoomResponse{
		Exists:        true,
		Active:        true,
		RoomCode:      cleanCode,
		RoomName:      ar.state.RoomName,
		HostName:      ar.state.HostName,
		ListenerCount: ar.state.ListenerCount,
	}
}

func (h *RoomHub) HandleWebSocket(w http.ResponseWriter, r *http.Request, roomCode string, upgrader *websocket.Upgrader) {
	cleanCode := NormalizeRoomCode(roomCode)
	if cleanCode == "" {
		http.Error(w, "invalid room code", http.StatusBadRequest)
		return
	}

	ar, err := h.getOrLoadRoom(r.Context(), cleanCode)
	if err != nil || ar == nil {
		http.Error(w, "room not found", http.StatusNotFound)
		return
	}

	q := r.URL.Query()
	role := q.Get("role")
	token := q.Get("token")
	participantID := strings.TrimSpace(q.Get("participantId"))
	if participantID == "" {
		if gen, gerr := generateRandomHex(8); gerr == nil {
			participantID = "anon_" + gen
		}
	}

	ar.mu.RLock()
	active := ar.state.Active
	expired := ar.state.ExpiresAtMs > 0 && time.Now().UnixMilli() > ar.state.ExpiresAtMs
	hostHash := ar.state.HostTokenHash
	ar.mu.RUnlock()

	if !active || expired {
		http.Error(w, "room ended or expired", http.StatusGone)
		return
	}

	isHost := role == "host" && token != "" && hashToken(token) == hostHash
	if role == "host" && !isHost {
		http.Error(w, "invalid host token", http.StatusForbidden)
		return
	}

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	c := &clientConn{
		participantID: participantID,
		isHost:        isHost,
		ws:            ws,
		send:          make(chan []byte, 32),
		stopCh:        make(chan struct{}),
	}

	ar.mu.Lock()
	if ar.idleDeleteTimer != nil {
		ar.idleDeleteTimer.Stop()
		ar.idleDeleteTimer = nil
	}
	ar.clients[c] = true
	ar.state.ListenerCount = countUniqueParticipants(ar.clients)
	snapshotCopy := ar.state
	ar.mu.Unlock()

	// Send initial full room snapshot directly to joining/reconnecting socket.
	h.sendDirect(c, WsOutboundMessage{
		Type:         "snapshot",
		Room:         &snapshotCopy,
		ServerTimeMs: time.Now().UnixMilli(),
	})

	// Broadcast updated listener count to everyone else in memory (0 Mongo writes).
	count := snapshotCopy.ListenerCount
	h.broadcast(ar, WsOutboundMessage{
		Type:          "listeners_updated",
		ListenerCount: &count,
		ServerTimeMs:  time.Now().UnixMilli(),
	}, c)

	go h.writePump(c)
	h.readPump(ar, c)
}

func countUniqueParticipants(clients map[*clientConn]bool) int {
	if len(clients) == 0 {
		return 0
	}
	seen := make(map[string]bool, len(clients))
	for c := range clients {
		seen[c.participantID] = true
	}
	return len(seen)
}

func (h *RoomHub) sendDirect(c *clientConn, msg WsOutboundMessage) {
	payload, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case c.send <- payload:
	case <-c.stopCh:
	default:
	}
}

func (h *RoomHub) broadcast(ar *activeRoom, msg WsOutboundMessage, skip *clientConn) {
	payload, err := json.Marshal(msg)
	if err != nil {
		return
	}
	ar.mu.RLock()
	targets := make([]*clientConn, 0, len(ar.clients))
	for c := range ar.clients {
		if skip != nil && c == skip {
			continue
		}
		targets = append(targets, c)
	}
	ar.mu.RUnlock()

	for _, c := range targets {
		select {
		case c.send <- payload:
		case <-c.stopCh:
		default:
			// Slow consumer dropped cleanly
		}
	}
}

func (h *RoomHub) writePump(c *clientConn) {
	ticker := time.NewTicker(wsPingPeriod)
	defer func() {
		ticker.Stop()
		_ = c.ws.Close()
	}()

	for {
		select {
		case <-c.stopCh:
			_ = c.ws.SetWriteDeadline(time.Now().Add(wsWriteWait))
			_ = c.ws.WriteMessage(websocket.CloseMessage, []byte{})
			return
		case msg := <-c.send:
			_ = c.ws.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := c.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (h *RoomHub) readPump(ar *activeRoom, c *clientConn) {
	defer func() {
		h.handleDisconnect(ar, c)
		c.closeSignal()
		_ = c.ws.Close()
	}()

	c.ws.SetReadLimit(64 * 1024)
	_ = c.ws.SetReadDeadline(time.Now().Add(wsPongWait))
	c.ws.SetPongHandler(func(string) error {
		_ = c.ws.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	for {
		_, raw, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		var in WsInboundMessage
		if err := json.Unmarshal(raw, &in); err != nil {
			continue
		}

		switch in.Type {
		case "time_ping":
			h.sendDirect(c, WsOutboundMessage{
				Type:         "time_pong",
				ClientTimeMs: in.ClientTimeMs,
				ServerTimeMs: time.Now().UnixMilli(),
			})

		case "state_sync":
			if !c.isHost {
				continue
			}
			nowMs := time.Now().UnixMilli()
			ar.mu.Lock()
			if !ar.state.Active {
				ar.mu.Unlock()
				continue
			}
			songChanged := ar.state.SongID != in.SongID
			ar.state.SongID = in.SongID
			ar.state.SongTitle = in.SongTitle
			ar.state.SongArtist = in.SongArtist
			ar.state.SongAlbum = in.SongAlbum
			ar.state.SongArtworkUrl = in.SongArtworkUrl
			ar.state.SongDurationSeconds = in.SongDurationSeconds
			if in.SongProviderID != "" {
				ar.state.SongProviderID = in.SongProviderID
			}
			ar.state.IsPlaying = in.IsPlaying
			adjPos := in.PositionMs
			if in.IsPlaying && in.LastUpdatedMs > 0 {
				deltaMs := nowMs - in.LastUpdatedMs
				if deltaMs > 0 && deltaMs < 3000 {
					adjPos += deltaMs
				}
			}
			ar.state.PositionMs = adjPos
			ar.state.LastUpdatedMs = nowMs
			snapshotCopy := ar.state
			shouldPersist := songChanged || ar.lastSavedID != in.SongID
			if shouldPersist {
				ar.lastSavedID = in.SongID
			}
			ar.mu.Unlock()

			// Instant fan-out in RAM to all listeners; zero Mongo writes on play/pause/seek!
			h.broadcast(ar, WsOutboundMessage{
				Type:         "state_sync",
				Room:         &snapshotCopy,
				ServerTimeMs: nowMs,
			}, c)

			// Persist to MongoDB only when the track actually changes so restart recovery stays fresh.
			if shouldPersist {
				go func(copyState RoomState) {
					ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
					defer cancel()
					if err := h.store.UpdatePlaybackSnapshot(ctx, &copyState); err != nil {
						log.Printf("[SYNC] Mongo track snapshot update error: %v", err)
					}
				}(snapshotCopy)
			}

		case "reaction":
			if !allowedEmojis[in.Emoji] {
				continue
			}
			id := strings.TrimSpace(in.ReactionID)
			if id == "" {
				if g, gerr := generateRandomHex(8); gerr == nil {
					id = g
				}
			}
			reaction := SyncReaction{
				ID:          id,
				Emoji:       in.Emoji,
				TimestampMs: time.Now().UnixMilli(),
			}
			ar.mu.Lock()
			ar.state.RecentReactions = append(ar.state.RecentReactions, reaction)
			if len(ar.state.RecentReactions) > maxReactions {
				ar.state.RecentReactions = ar.state.RecentReactions[len(ar.state.RecentReactions)-maxReactions:]
			}
			ar.mu.Unlock()

			h.broadcast(ar, WsOutboundMessage{
				Type:         "reaction",
				Reaction:     &reaction,
				ServerTimeMs: time.Now().UnixMilli(),
			}, nil)

		case "leave":
			if c.isHost {
				h.closeRoomAsHost(ar)
			}
			return
		}
	}
}

func (h *RoomHub) handleDisconnect(ar *activeRoom, c *clientConn) {
	ar.mu.Lock()
	if !ar.clients[c] {
		ar.mu.Unlock()
		return
	}
	delete(ar.clients, c)
	newCount := countUniqueParticipants(ar.clients)
	ar.state.ListenerCount = newCount
	stillActive := ar.state.Active
	roomCode := ar.state.RoomCode
	remainingClients := len(ar.clients)
	ar.mu.Unlock()

	if stillActive && remainingClients > 0 {
		h.broadcast(ar, WsOutboundMessage{
			Type:          "listeners_updated",
			ListenerCount: &newCount,
			ServerTimeMs:  time.Now().UnixMilli(),
		}, nil)
	}

	if remainingClients == 0 {
		// Wait briefly for quick reconnects, then purge abandoned room from RAM and MongoDB.
		ar.mu.Lock()
		if ar.idleDeleteTimer != nil {
			ar.idleDeleteTimer.Stop()
		}
		ar.idleDeleteTimer = time.AfterFunc(60*time.Second, func() {
			h.cleanupIdleRoom(roomCode)
		})
		ar.mu.Unlock()
	}
}

func (h *RoomHub) cleanupIdleRoom(roomCode string) {
	h.mu.Lock()
	ar, ok := h.rooms[roomCode]
	if !ok {
		h.mu.Unlock()
		return
	}
	ar.mu.Lock()
	empty := len(ar.clients) == 0
	if empty {
		ar.idleDeleteTimer = nil
	}
	ar.mu.Unlock()
	if !empty {
		h.mu.Unlock()
		return
	}
	delete(h.rooms, roomCode)
	h.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	_ = h.store.DeleteRoom(ctx, roomCode)
}

func (h *RoomHub) closeRoomAsHost(ar *activeRoom) {
	ar.mu.Lock()
	if !ar.state.Active {
		ar.mu.Unlock()
		return
	}
	if ar.idleDeleteTimer != nil {
		ar.idleDeleteTimer.Stop()
		ar.idleDeleteTimer = nil
	}
	ar.state.Active = false
	ar.state.ListenerCount = 0
	roomCode := ar.state.RoomCode
	ar.mu.Unlock()

	h.broadcast(ar, WsOutboundMessage{
		Type:         "room_closed",
		Reason:       "Host ended the Listen Together room",
		ServerTimeMs: time.Now().UnixMilli(),
	}, nil)

	h.mu.Lock()
	if cur, ok := h.rooms[roomCode]; ok && cur == ar {
		delete(h.rooms, roomCode)
	}
	h.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_ = h.store.DeleteRoom(ctx, roomCode)
	}()
}
