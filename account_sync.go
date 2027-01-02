package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	sessionTokenPrefix = "lfq_sess_"
	qrPairingTTL       = 3 * time.Minute
)

type DeviceSessionDoc struct {
	SessionID    string `bson:"_id" json:"sessionId"`
	UserKey      string `bson:"userKey" json:"userKey"`
	UID          string `bson:"uid" json:"uid"`
	Email        string `bson:"email" json:"email"`
	DisplayName  string `bson:"displayName" json:"displayName"`
	PhotoURL     string `bson:"photoUrl,omitempty" json:"photoUrl,omitempty"`
	DeviceID     string `bson:"deviceId" json:"deviceId"`
	DeviceName   string `bson:"deviceName" json:"deviceName"`
	Platform     string `bson:"platform" json:"platform"` // "android", "tv", "windows"
	TokenHash    string `bson:"-" json:"-"`
	TokenHashDB  string `bson:"tokenHash" json:"-"`
	CreatedAtMs  int64  `bson:"createdAtMs" json:"createdAtMs"`
	LastActiveMs int64  `bson:"lastActiveAtMs" json:"lastActiveAtMs"`
	Revoked      bool   `bson:"revoked" json:"revoked"`
	IsCurrent    bool   `bson:"-" json:"isCurrent"`
}

type QrPairingDoc struct {
	PairingID    string    `bson:"_id" json:"pairingId"`
	Code         string    `bson:"code" json:"code"`
	DeviceID     string    `bson:"deviceId" json:"deviceId"`
	DeviceName   string    `bson:"deviceName" json:"deviceName"`
	Platform     string    `bson:"platform" json:"platform"`
	Approved     bool      `bson:"approved" json:"approved"`
	Claimed      bool      `bson:"claimed" json:"-"`
	UID          string    `bson:"uid,omitempty" json:"uid,omitempty"`
	Email        string    `bson:"email,omitempty" json:"email,omitempty"`
	DisplayName  string    `bson:"displayName,omitempty" json:"displayName,omitempty"`
	PhotoURL     string    `bson:"photoUrl,omitempty" json:"photoUrl,omitempty"`
	SessionID    string    `bson:"sessionId,omitempty" json:"sessionId,omitempty"`
	SessionToken string    `bson:"sessionToken,omitempty" json:"sessionToken,omitempty"`
	CreatedAtMs  int64     `bson:"createdAtMs" json:"createdAtMs"`
	ExpiresAtMs  int64     `bson:"expiresAtMs" json:"expiresAtMs"`
	ExpiresAt    time.Time `bson:"expiresAt" json:"-"`
}

type SyncedSongRecord struct {
	ID                string `bson:"id" json:"id"`
	SongID            string `bson:"songId,omitempty" json:"songId,omitempty"`
	Title             string `bson:"title" json:"title"`
	Artist            string `bson:"artist" json:"artist"`
	Album             string `bson:"album" json:"album"`
	ArtworkURL        string `bson:"artworkUrl" json:"artworkUrl"`
	HighResArtworkURL string `bson:"highResArtworkUrl,omitempty" json:"highResArtworkUrl,omitempty"`
	SourceURL         string `bson:"sourceUrl,omitempty" json:"sourceUrl,omitempty"`
	DurationSeconds   int64  `bson:"durationSeconds" json:"durationSeconds"`
	ProviderID        string `bson:"providerId" json:"providerId"`
	AddedAt           int64  `bson:"addedAt" json:"addedAt"`
	IsFavorite        bool   `bson:"isFavorite,omitempty" json:"isFavorite,omitempty"`
	UpdatedAtMs       int64  `bson:"updatedAtMs" json:"updatedAtMs"`
}

func normalizeSyncedSong(sng *SyncedSongRecord, fallbackNowMs int64) {
	if sng.ID == "" && sng.SongID != "" {
		sng.ID = sng.SongID
	}
	if sng.SongID == "" && sng.ID != "" {
		sng.SongID = sng.ID
	}
	if sng.UpdatedAtMs <= 0 {
		if sng.AddedAt > 0 {
			sng.UpdatedAtMs = sng.AddedAt
		} else {
			sng.UpdatedAtMs = fallbackNowMs
		}
	}
	if sng.AddedAt <= 0 {
		sng.AddedAt = sng.UpdatedAtMs
	}
}

type SyncedFavoriteTombstone struct {
	IsFavorite  bool  `bson:"isFavorite" json:"isFavorite"`
	UpdatedAtMs int64 `bson:"updatedAtMs" json:"updatedAtMs"`
}

type SyncedPlaylistRecord struct {
	ID          string             `bson:"id" json:"id"`
	Name        string             `bson:"name" json:"name"`
	Description string             `bson:"description,omitempty" json:"description,omitempty"`
	ArtworkURL  string             `bson:"artworkUrl,omitempty" json:"artworkUrl,omitempty"`
	SongIDs     []string           `bson:"songIds" json:"songIds"`
	Songs       []SyncedSongRecord `bson:"songs,omitempty" json:"songs,omitempty"`
	CreatedAt   int64              `bson:"createdAt" json:"createdAt"`
	UpdatedAtMs int64              `bson:"updatedAtMs" json:"updatedAtMs"`
	Source      string             `bson:"source,omitempty" json:"source,omitempty"`
}

type UserLibraryDoc struct {
	UserKey          string                             `bson:"_id" json:"userKey"`
	UID              string                             `bson:"uid" json:"uid"`
	Email            string                             `bson:"email" json:"email"`
	DisplayName      string                             `bson:"displayName,omitempty" json:"displayName,omitempty"`
	PhotoURL         string                             `bson:"photoUrl,omitempty" json:"photoUrl,omitempty"`
	Favorites        []SyncedSongRecord                 `bson:"favorites" json:"favorites"`
	FavoriteToggles  map[string]SyncedFavoriteTombstone `bson:"favoriteToggles" json:"favoriteToggles"`
	Playlists        []SyncedPlaylistRecord             `bson:"playlists" json:"playlists"`
	DeletedPlaylists map[string]int64                   `bson:"deletedPlaylists" json:"deletedPlaylists"`
	UpdatedAtMs      int64                              `bson:"updatedAtMs" json:"updatedAtMs"`
}

type AccountSyncService struct {
	store     *RoomStore
	analytics *AnalyticsService
	syncHub   *UserSyncHub
	memMu     sync.RWMutex
	memSess   map[string]DeviceSessionDoc
	memQR     map[string]QrPairingDoc
	memLib    map[string]UserLibraryDoc
}

func NewAccountSyncService(store *RoomStore, analytics *AnalyticsService) *AccountSyncService {
	return &AccountSyncService{
		store:     store,
		analytics: analytics,
		syncHub:   NewUserSyncHub(),
		memSess:   make(map[string]DeviceSessionDoc),
		memQR:     make(map[string]QrPairingDoc),
		memLib:    make(map[string]UserLibraryDoc),
	}
}

func normalizeEmailKey(email, uid string) string {
	cleaned := strings.ToLower(strings.TrimSpace(email))
	if cleaned != "" && strings.Contains(cleaned, "@") {
		return cleaned
	}
	return strings.TrimSpace(uid)
}

func sanitizePlatform(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "tv", "android_tv":
		return "tv"
	case "windows", "desktop":
		return "windows"
	default:
		return "android"
	}
}

func generateSixDigitCode() string {
	const digits = "0123456789"
	out := make([]byte, 6)
	maxIdx := big.NewInt(10)
	for i := range out {
		n, err := rand.Int(rand.Reader, maxIdx)
		if err != nil {
			out[i] = '4'
		} else {
			out[i] = digits[n.Int64()]
		}
	}
	return string(out)
}

type authedIdentity struct {
	UserKey        string
	UID            string
	Email          string
	DisplayName    string
	PhotoURL       string
	SessionID      string
	CallerPlatform string
}

func (s *AccountSyncService) resolveAuth(ctx context.Context, r *http.Request) (*authedIdentity, error) {
	token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if token == "" {
		token = strings.TrimSpace(r.Header.Get("X-Session-Token"))
	}
	if token == "" {
		token = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if token == "" {
		return nil, errors.New("missing authentication token")
	}

	if strings.HasPrefix(token, sessionTokenPrefix) {
		tokHash := hashToken(token)
		sess, err := s.findSessionByTokenHash(ctx, tokHash)
		if err != nil {
			return nil, errors.New("database_unavailable")
		}
		if sess == nil || sess.Revoked {
			return nil, errors.New("session_revoked")
		}
		_ = s.touchSession(ctx, sess.SessionID)
		return &authedIdentity{
			UserKey:        sess.UserKey,
			UID:            sess.UID,
			Email:          sess.Email,
			DisplayName:    sess.DisplayName,
			PhotoURL:       sess.PhotoURL,
			SessionID:      sess.SessionID,
			CallerPlatform: sess.Platform,
		}, nil
	}

	claims, err := s.analytics.VerifyAnyFirebaseIDToken(ctx, token)
	if err != nil {
		return nil, err
	}
	if claims.Email == "" {
		return nil, errors.New("email_required")
	}

	callerPlatform := strings.TrimSpace(r.Header.Get("X-Client-Platform"))
	reqSessID := strings.TrimSpace(r.Header.Get("X-Session-Id"))
	if reqSessID == "" {
		reqSessID = strings.TrimSpace(r.URL.Query().Get("sessionId"))
	}
	if reqSessID != "" {
		sess, _ := s.findSessionByID(ctx, reqSessID)
		if sess != nil && sess.UserKey == normalizeEmailKey(claims.Email, claims.UID) && sess.Revoked {
			return nil, errors.New("session_revoked")
		}
		if sess != nil && sess.UserKey == normalizeEmailKey(claims.Email, claims.UID) {
			_ = s.touchSession(ctx, reqSessID)
			if callerPlatform == "" {
				callerPlatform = sess.Platform
			}
		}
	}

	return &authedIdentity{
		UserKey:        normalizeEmailKey(claims.Email, claims.UID),
		UID:            claims.UID,
		Email:          claims.Email,
		DisplayName:    claims.Name,
		PhotoURL:       claims.Picture,
		SessionID:      strings.TrimSpace(r.Header.Get("X-Session-Id")),
		CallerPlatform: callerPlatform,
	}, nil
}

func (s *AccountSyncService) findSessionByTokenHash(ctx context.Context, tokenHash string) (*DeviceSessionDoc, error) {
	col := s.store.AccountSessionsCol()
	if col == nil {
		s.memMu.RLock()
		defer s.memMu.RUnlock()
		for _, doc := range s.memSess {
			if doc.TokenHashDB == tokenHash {
				copyDoc := doc
				return &copyDoc, nil
			}
		}
		return nil, nil
	}
	var doc DeviceSessionDoc
	err := col.FindOne(ctx, bson.M{"tokenHash": tokenHash}).Decode(&doc)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &doc, nil
}

func (s *AccountSyncService) findSessionByID(ctx context.Context, sessionID string) (*DeviceSessionDoc, error) {
	col := s.store.AccountSessionsCol()
	if col == nil {
		s.memMu.RLock()
		defer s.memMu.RUnlock()
		doc, ok := s.memSess[sessionID]
		if !ok {
			return nil, nil
		}
		return &doc, nil
	}
	var doc DeviceSessionDoc
	err := col.FindOne(ctx, bson.M{"_id": sessionID}).Decode(&doc)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &doc, nil
}

func (s *AccountSyncService) touchSession(ctx context.Context, sessionID string) error {
	nowMs := time.Now().UTC().UnixMilli()
	col := s.store.AccountSessionsCol()
	if col == nil {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		if doc, ok := s.memSess[sessionID]; ok {
			doc.LastActiveMs = nowMs
			s.memSess[sessionID] = doc
		}
		return nil
	}
	_, err := col.UpdateOne(ctx, bson.M{"_id": sessionID}, bson.M{"$set": bson.M{"lastActiveAtMs": nowMs}})
	return err
}

func (s *AccountSyncService) lookupStoredPhotoURL(ctx context.Context, userKey string) string {
	cleanKey := strings.TrimSpace(userKey)
	if cleanKey == "" {
		return ""
	}
	libCol := s.store.UserLibrariesCol()
	sessCol := s.store.AccountSessionsCol()
	if libCol == nil || sessCol == nil {
		s.memMu.RLock()
		defer s.memMu.RUnlock()
		if lib, ok := s.memLib[cleanKey]; ok && strings.HasPrefix(lib.PhotoURL, "https://") {
			return lib.PhotoURL
		}
		for _, sess := range s.memSess {
			if sess.UserKey == cleanKey && strings.HasPrefix(sess.PhotoURL, "https://") {
				return sess.PhotoURL
			}
		}
		return ""
	}
	var lib UserLibraryDoc
	if err := libCol.FindOne(ctx, bson.M{"_id": cleanKey}).Decode(&lib); err == nil {
		if strings.HasPrefix(lib.PhotoURL, "https://") {
			return lib.PhotoURL
		}
	}
	var sess DeviceSessionDoc
	if err := sessCol.FindOne(ctx, bson.M{"userKey": cleanKey, "photoUrl": bson.M{"$regex": "^https://"}}).Decode(&sess); err == nil {
		return sess.PhotoURL
	}
	return ""
}

func (s *AccountSyncService) createOrRefreshSession(ctx context.Context, id authedIdentity, deviceID, deviceName, platform string) (DeviceSessionDoc, string, error) {
	nowMs := time.Now().UTC().UnixMilli()
	if id.PhotoURL == "" {
		id.PhotoURL = s.lookupStoredPhotoURL(ctx, id.UserKey)
	} else if strings.HasPrefix(id.PhotoURL, "https://") {
		if libCol := s.store.UserLibrariesCol(); libCol != nil {
			_, _ = libCol.UpdateOne(ctx, bson.M{"_id": id.UserKey}, bson.M{"$set": bson.M{"photoUrl": id.PhotoURL}})
		} else {
			s.memMu.Lock()
			if lib, ok := s.memLib[id.UserKey]; ok {
				lib.PhotoURL = id.PhotoURL
				s.memLib[id.UserKey] = lib
			}
			s.memMu.Unlock()
		}
	}
	cleanDeviceID := strings.TrimSpace(deviceID)
	if cleanDeviceID == "" {
		randPart, _ := generateRandomHex(8)
		cleanDeviceID = "dev_" + randPart
	}
	cleanName := strings.TrimSpace(deviceName)
	if cleanName == "" {
		cleanName = "LofiQ Device"
	}
	if len(cleanName) > 64 {
		cleanName = cleanName[:64]
	}
	plat := sanitizePlatform(platform)

	rawHex, err := generateRandomHex(24)
	if err != nil {
		return DeviceSessionDoc{}, "", err
	}
	rawToken := sessionTokenPrefix + rawHex
	tokHash := hashToken(rawToken)

	col := s.store.AccountSessionsCol()
	if col == nil {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		var reuseID string
		for k, v := range s.memSess {
			if v.UserKey == id.UserKey && v.DeviceID == cleanDeviceID {
				reuseID = k
				break
			}
		}
		if reuseID == "" {
			sid, _ := generateRandomHex(10)
			reuseID = "sess_" + sid
		}
		doc := DeviceSessionDoc{
			SessionID:    reuseID,
			UserKey:      id.UserKey,
			UID:          id.UID,
			Email:        id.Email,
			DisplayName:  id.DisplayName,
			PhotoURL:     id.PhotoURL,
			DeviceID:     cleanDeviceID,
			DeviceName:   cleanName,
			Platform:     plat,
			TokenHashDB:  tokHash,
			CreatedAtMs:  nowMs,
			LastActiveMs: nowMs,
			Revoked:      false,
			IsCurrent:    true,
		}
		s.memSess[reuseID] = doc
		return doc, rawToken, nil
	}

	var existing DeviceSessionDoc
	findErr := col.FindOne(ctx, bson.M{"userKey": id.UserKey, "deviceId": cleanDeviceID}).Decode(&existing)
	sessionID := existing.SessionID
	createdAt := existing.CreatedAtMs
	if findErr != nil || sessionID == "" {
		sid, _ := generateRandomHex(10)
		sessionID = "sess_" + sid
		createdAt = nowMs
	}

	doc := DeviceSessionDoc{
		SessionID:    sessionID,
		UserKey:      id.UserKey,
		UID:          id.UID,
		Email:        id.Email,
		DisplayName:  id.DisplayName,
		PhotoURL:     id.PhotoURL,
		DeviceID:     cleanDeviceID,
		DeviceName:   cleanName,
		Platform:     plat,
		TokenHashDB:  tokHash,
		CreatedAtMs:  createdAt,
		LastActiveMs: nowMs,
		Revoked:      false,
		IsCurrent:    true,
	}

	_, err = col.ReplaceOne(ctx, bson.M{"_id": sessionID}, doc, options.Replace().SetUpsert(true))
	if err != nil {
		return DeviceSessionDoc{}, "", err
	}
	return doc, rawToken, nil
}

func (s *AccountSyncService) ListSessions(ctx context.Context, id *authedIdentity) ([]DeviceSessionDoc, error) {
	col := s.store.AccountSessionsCol()
	out := []DeviceSessionDoc{}
	if col == nil {
		s.memMu.RLock()
		defer s.memMu.RUnlock()
		for _, v := range s.memSess {
			if v.UserKey == id.UserKey && !v.Revoked {
				v.IsCurrent = (v.SessionID == id.SessionID && id.SessionID != "")
				out = append(out, v)
			}
		}
	} else {
		cur, err := col.Find(ctx, bson.M{"userKey": id.UserKey, "revoked": false})
		if err != nil {
			return nil, err
		}
		defer cur.Close(ctx)
		for cur.Next(ctx) {
			var v DeviceSessionDoc
			if err := cur.Decode(&v); err == nil {
				v.IsCurrent = (v.SessionID == id.SessionID && id.SessionID != "")
				out = append(out, v)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].LastActiveMs > out[j].LastActiveMs
	})
	return out, nil
}

func (s *AccountSyncService) RevokeSessions(ctx context.Context, id *authedIdentity, targetSessionID string, revokeOthers bool) (int64, error) {
	col := s.store.AccountSessionsCol()
	if col == nil {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		var count int64
		for k, v := range s.memSess {
			if v.UserKey != id.UserKey || v.Revoked {
				continue
			}
			if (revokeOthers && k != id.SessionID) || (!revokeOthers && k == targetSessionID) {
				v.Revoked = true
				s.memSess[k] = v
				count++
			}
		}
		return count, nil
	}

	filter := bson.M{"userKey": id.UserKey, "revoked": false}
	if revokeOthers {
		if id.SessionID != "" {
			filter["_id"] = bson.M{"$ne": id.SessionID}
		}
	} else {
		if strings.TrimSpace(targetSessionID) == "" {
			return 0, errors.New("sessionId required")
		}
		filter["_id"] = strings.TrimSpace(targetSessionID)
	}
	res, err := col.UpdateMany(ctx, filter, bson.M{"$set": bson.M{"revoked": true}})
	if err != nil {
		return 0, err
	}
	return res.ModifiedCount, nil
}

func (s *AccountSyncService) CreateQRPairing(ctx context.Context, deviceID, deviceName, platform string) (QrPairingDoc, error) {
	pid, err := generateRandomHex(12)
	if err != nil {
		return QrPairingDoc{}, err
	}
	code := generateSixDigitCode()
	now := time.Now().UTC()
	exp := now.Add(qrPairingTTL)

	cleanName := strings.TrimSpace(deviceName)
	if cleanName == "" {
		cleanName = "LofiQ Device"
	}
	if len(cleanName) > 64 {
		cleanName = cleanName[:64]
	}

	doc := QrPairingDoc{
		PairingID:   pid,
		Code:        code,
		DeviceID:    strings.TrimSpace(deviceID),
		DeviceName:  cleanName,
		Platform:    sanitizePlatform(platform),
		Approved:    false,
		CreatedAtMs: now.UnixMilli(),
		ExpiresAtMs: exp.UnixMilli(),
		ExpiresAt:   exp,
	}

	col := s.store.QrPairingsCol()
	if col == nil {
		s.memMu.Lock()
		s.memQR[pid] = doc
		s.memMu.Unlock()
		return doc, nil
	}

	if _, err := col.InsertOne(ctx, doc); err != nil {
		return QrPairingDoc{}, err
	}
	return doc, nil
}

func (s *AccountSyncService) ApproveQRPairing(ctx context.Context, id *authedIdentity, pairingID, code string) (*QrPairingDoc, error) {
	cleanPID := strings.TrimSpace(pairingID)
	cleanCode := strings.TrimSpace(code)
	if cleanPID == "" && cleanCode == "" {
		return nil, errors.New("pairingId or code required")
	}

	nowMs := time.Now().UTC().UnixMilli()
	var doc QrPairingDoc
	col := s.store.QrPairingsCol()
	if col == nil {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		found := false
		for _, v := range s.memQR {
			if (cleanPID != "" && v.PairingID == cleanPID) || (cleanPID == "" && v.Code == cleanCode) {
				doc = v
				found = true
				break
			}
		}
		if !found {
			return nil, errors.New("pairing request not found or expired")
		}
		if doc.Approved {
			return nil, errors.New("pairing request already used")
		}
		if nowMs > doc.ExpiresAtMs {
			return nil, errors.New("pairing request expired")
		}
		if cleanCode != "" && doc.Code != cleanCode {
			return nil, errors.New("invalid pairing code")
		}
	} else {
		filter := bson.M{}
		if cleanPID != "" {
			filter["_id"] = cleanPID
		} else {
			filter["code"] = cleanCode
		}
		if err := col.FindOne(ctx, filter).Decode(&doc); err != nil {
			return nil, errors.New("pairing request not found or expired")
		}
		if doc.Approved {
			return nil, errors.New("pairing request already used")
		}
		if nowMs > doc.ExpiresAtMs {
			return nil, errors.New("pairing request expired")
		}
		if cleanCode != "" && doc.Code != cleanCode {
			return nil, errors.New("invalid pairing code")
		}
	}

	sess, rawToken, err := s.createOrRefreshSession(ctx, *id, doc.DeviceID, doc.DeviceName, doc.Platform)
	if err != nil {
		return nil, err
	}

	doc.Approved = true
	doc.UID = id.UID
	doc.Email = id.Email
	doc.DisplayName = id.DisplayName
	doc.PhotoURL = id.PhotoURL
	doc.SessionID = sess.SessionID
	doc.SessionToken = rawToken

	if col == nil {
		s.memMu.Lock()
		s.memQR[doc.PairingID] = doc
		s.memMu.Unlock()
	} else {
		_, err = col.UpdateOne(
			ctx,
			bson.M{"_id": doc.PairingID, "approved": false},
			bson.M{"$set": bson.M{
				"approved":     true,
				"uid":          id.UID,
				"email":        id.Email,
				"displayName":  id.DisplayName,
				"photoUrl":     id.PhotoURL,
				"sessionId":    sess.SessionID,
				"sessionToken": rawToken,
			}},
		)
		if err != nil {
			return nil, err
		}
	}
	return &doc, nil
}

func (s *AccountSyncService) GetQRStatus(ctx context.Context, pairingID string) (map[string]any, error) {
	cleanPID := strings.TrimSpace(pairingID)
	if cleanPID == "" {
		return nil, errors.New("pairingId required")
	}

	nowMs := time.Now().UTC().UnixMilli()
	var doc QrPairingDoc
	col := s.store.QrPairingsCol()
	if col == nil {
		s.memMu.Lock()
		defer s.memMu.Unlock()
		v, ok := s.memQR[cleanPID]
		if !ok || nowMs > v.ExpiresAtMs {
			return map[string]any{"status": "expired"}, nil
		}
		if !v.Approved {
			return map[string]any{"status": "pending", "expiresAtMs": v.ExpiresAtMs}, nil
		}
		if v.Claimed || strings.TrimSpace(v.SessionToken) == "" {
			return map[string]any{"status": "already_claimed"}, nil
		}
		tok := v.SessionToken
		v.SessionToken = ""
		v.Claimed = true
		s.memQR[cleanPID] = v
		return map[string]any{
			"status":       "approved",
			"uid":          v.UID,
			"email":        v.Email,
			"displayName":  v.DisplayName,
			"photoUrl":     v.PhotoURL,
			"sessionId":    v.SessionID,
			"sessionToken": tok,
		}, nil
	}

	if err := col.FindOne(ctx, bson.M{"_id": cleanPID}).Decode(&doc); err != nil {
		return map[string]any{"status": "expired"}, nil
	}
	if nowMs > doc.ExpiresAtMs {
		return map[string]any{"status": "expired"}, nil
	}
	if !doc.Approved {
		return map[string]any{"status": "pending", "expiresAtMs": doc.ExpiresAtMs}, nil
	}
	if doc.Claimed || strings.TrimSpace(doc.SessionToken) == "" {
		return map[string]any{"status": "already_claimed"}, nil
	}

	// Atomically claim the one-time sessionToken so concurrent polls can never receive an empty token.
	var claimedDoc QrPairingDoc
	claimErr := col.FindOneAndUpdate(
		ctx,
		bson.M{"_id": cleanPID, "approved": true, "claimed": bson.M{"$ne": true}, "sessionToken": bson.M{"$ne": ""}},
		bson.M{"$set": bson.M{"sessionToken": "", "claimed": true}},
		options.FindOneAndUpdate().SetReturnDocument(options.Before),
	).Decode(&claimedDoc)
	if claimErr != nil || strings.TrimSpace(claimedDoc.SessionToken) == "" {
		return map[string]any{"status": "already_claimed"}, nil
	}

	return map[string]any{
		"status":       "approved",
		"uid":          claimedDoc.UID,
		"email":        claimedDoc.Email,
		"displayName":  claimedDoc.DisplayName,
		"photoUrl":     claimedDoc.PhotoURL,
		"sessionId":    claimedDoc.SessionID,
		"sessionToken": claimedDoc.SessionToken,
	}, nil
}

func (s *AccountSyncService) GetLibrary(ctx context.Context, id *authedIdentity) (UserLibraryDoc, error) {
	resolvedPhoto := id.PhotoURL
	if resolvedPhoto == "" {
		resolvedPhoto = s.lookupStoredPhotoURL(ctx, id.UserKey)
	}
	empty := UserLibraryDoc{
		UserKey:          id.UserKey,
		UID:              id.UID,
		Email:            id.Email,
		DisplayName:      id.DisplayName,
		PhotoURL:         resolvedPhoto,
		Favorites:        []SyncedSongRecord{},
		FavoriteToggles:  map[string]SyncedFavoriteTombstone{},
		Playlists:        []SyncedPlaylistRecord{},
		DeletedPlaylists: map[string]int64{},
		UpdatedAtMs:      0,
	}

	col := s.store.UserLibrariesCol()
	if col == nil {
		s.memMu.RLock()
		defer s.memMu.RUnlock()
		if doc, ok := s.memLib[id.UserKey]; ok {
			if doc.PhotoURL == "" {
				doc.PhotoURL = resolvedPhoto
			}
			return doc, nil
		}
		return empty, nil
	}

	var doc UserLibraryDoc
	err := col.FindOne(ctx, bson.M{"_id": id.UserKey}).Decode(&doc)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, nil
		}
		return empty, err
	}
	if doc.PhotoURL == "" {
		doc.PhotoURL = resolvedPhoto
	}
	if doc.Favorites == nil {
		doc.Favorites = []SyncedSongRecord{}
	}
	if doc.FavoriteToggles == nil {
		doc.FavoriteToggles = map[string]SyncedFavoriteTombstone{}
	}
	if doc.Playlists == nil {
		doc.Playlists = []SyncedPlaylistRecord{}
	}
	if doc.DeletedPlaylists == nil {
		doc.DeletedPlaylists = map[string]int64{}
	}
	return doc, nil
}

func (s *AccountSyncService) MergeAndSaveLibrary(ctx context.Context, id *authedIdentity, incoming UserLibraryDoc) (UserLibraryDoc, error) {
	nowMs := time.Now().UTC().UnixMilli()
	current, err := s.GetLibrary(ctx, id)
	if err != nil {
		return current, err
	}

	toggles := make(map[string]SyncedFavoriteTombstone, len(current.FavoriteToggles)+len(incoming.FavoriteToggles))
	for k, v := range current.FavoriteToggles {
		toggles[k] = v
	}
	songsByID := make(map[string]SyncedSongRecord, len(current.Favorites)+len(incoming.Favorites))
	for _, sng := range current.Favorites {
		normalizeSyncedSong(&sng, nowMs)
		if sng.ID != "" {
			songsByID[sng.ID] = sng
			if _, ok := toggles[sng.ID]; !ok {
				toggles[sng.ID] = SyncedFavoriteTombstone{IsFavorite: true, UpdatedAtMs: sng.UpdatedAtMs}
			}
		}
	}

	for k, incTog := range incoming.FavoriteToggles {
		if prev, ok := toggles[k]; !ok || incTog.UpdatedAtMs >= prev.UpdatedAtMs {
			toggles[k] = incTog
		}
	}

	for _, sng := range incoming.Favorites {
		normalizeSyncedSong(&sng, nowMs)
		if sng.ID == "" {
			continue
		}
		if prev, ok := songsByID[sng.ID]; !ok || sng.UpdatedAtMs >= prev.UpdatedAtMs {
			songsByID[sng.ID] = sng
		}
		if _, hasTog := incoming.FavoriteToggles[sng.ID]; !hasTog {
			if prevTog, ok := toggles[sng.ID]; !ok || sng.UpdatedAtMs >= prevTog.UpdatedAtMs {
				toggles[sng.ID] = SyncedFavoriteTombstone{IsFavorite: true, UpdatedAtMs: sng.UpdatedAtMs}
			}
		}
	}

	mergedFavs := make([]SyncedSongRecord, 0, len(songsByID))
	for songID, sng := range songsByID {
		tog, hasTog := toggles[songID]
		if hasTog && !tog.IsFavorite {
			continue
		}
		sng.IsFavorite = true
		normalizeSyncedSong(&sng, nowMs)
		mergedFavs = append(mergedFavs, sng)
	}
	sort.Slice(mergedFavs, func(i, j int) bool {
		return mergedFavs[i].AddedAt > mergedFavs[j].AddedAt
	})

	deletedPls := make(map[string]int64, len(current.DeletedPlaylists)+len(incoming.DeletedPlaylists))
	for pid, ts := range current.DeletedPlaylists {
		deletedPls[pid] = ts
	}
	for pid, ts := range incoming.DeletedPlaylists {
		if prev, ok := deletedPls[pid]; !ok || ts > prev {
			deletedPls[pid] = ts
		}
	}

	plsByID := make(map[string]SyncedPlaylistRecord, len(current.Playlists)+len(incoming.Playlists))
	for _, pl := range current.Playlists {
		if pl.ID != "" {
			for i := range pl.Songs {
				normalizeSyncedSong(&pl.Songs[i], nowMs)
			}
			plsByID[pl.ID] = pl
		}
	}
	for _, pl := range incoming.Playlists {
		if pl.ID == "" {
			continue
		}
		for i := range pl.Songs {
			normalizeSyncedSong(&pl.Songs[i], nowMs)
		}
		if len(pl.SongIDs) == 0 && len(pl.Songs) > 0 {
			ids := make([]string, 0, len(pl.Songs))
			for _, ps := range pl.Songs {
				if ps.ID != "" {
					ids = append(ids, ps.ID)
				}
			}
			pl.SongIDs = ids
		}
		if pl.SongIDs == nil {
			pl.SongIDs = []string{}
		}
		if pl.UpdatedAtMs <= 0 {
			pl.UpdatedAtMs = nowMs
		}
		if prev, ok := plsByID[pl.ID]; !ok || pl.UpdatedAtMs >= prev.UpdatedAtMs {
			if len(pl.Songs) == 0 && len(prev.Songs) > 0 && pl.UpdatedAtMs == prev.UpdatedAtMs {
				pl.Songs = prev.Songs
			}
			plsByID[pl.ID] = pl
		}
	}

	mergedPls := make([]SyncedPlaylistRecord, 0, len(plsByID))
	for pid, pl := range plsByID {
		if delTs, isDel := deletedPls[pid]; isDel && delTs >= pl.UpdatedAtMs {
			continue
		}
		mergedPls = append(mergedPls, pl)
	}
	sort.Slice(mergedPls, func(i, j int) bool {
		return mergedPls[i].UpdatedAtMs > mergedPls[j].UpdatedAtMs
	})

	resolvedPhoto := id.PhotoURL
	if resolvedPhoto == "" {
		resolvedPhoto = current.PhotoURL
	}
	if resolvedPhoto == "" && strings.HasPrefix(incoming.PhotoURL, "https://") {
		resolvedPhoto = incoming.PhotoURL
	}
	if resolvedPhoto == "" {
		resolvedPhoto = s.lookupStoredPhotoURL(ctx, id.UserKey)
	}

	out := UserLibraryDoc{
		UserKey:          id.UserKey,
		UID:              id.UID,
		Email:            id.Email,
		DisplayName:      id.DisplayName,
		PhotoURL:         resolvedPhoto,
		Favorites:        mergedFavs,
		FavoriteToggles:  toggles,
		Playlists:        mergedPls,
		DeletedPlaylists: deletedPls,
		UpdatedAtMs:      nowMs,
	}

	col := s.store.UserLibrariesCol()
	if col == nil {
		s.memMu.Lock()
		s.memLib[id.UserKey] = out
		s.memMu.Unlock()
		return out, nil
	}

	if _, err := col.ReplaceOne(ctx, bson.M{"_id": id.UserKey}, out, options.Replace().SetUpsert(true)); err != nil {
		return out, err
	}
	return out, nil
}

func (s *AccountSyncService) RegisterRoutes(
	mux *http.ServeMux,
	requireAppKey func(*http.Request) bool,
	limiter *rateBucket,
) {
	applySyncCors := func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if isAnalyticsAllowedOrigin(origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-App-Key, X-Session-Token, X-Session-Id")
		w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
	}

	mux.HandleFunc("/api/auth/session", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		id, err := s.resolveAuth(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if err.Error() == "database_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8*1024)
		var req struct {
			DeviceID   string `json:"deviceId"`
			DeviceName string `json:"deviceName"`
			Platform   string `json:"platform"`
			PhotoURL   string `json:"photoUrl"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if id.PhotoURL == "" && strings.HasPrefix(strings.TrimSpace(req.PhotoURL), "https://") {
			id.PhotoURL = strings.TrimSpace(req.PhotoURL)
		}
		sess, rawTok, err := s.createOrRefreshSession(r.Context(), *id, req.DeviceID, req.DeviceName, req.Platform)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "session_create_failed"})
			return
		}
		s.syncHub.BroadcastSessionsChanged(sess.UserKey, sess.SessionID)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":           true,
			"sessionId":    sess.SessionID,
			"sessionToken": rawTok,
			"uid":          sess.UID,
			"email":        sess.Email,
			"displayName":  sess.DisplayName,
			"photoUrl":     sess.PhotoURL,
			"platform":     sess.Platform,
		})
	})

	mux.HandleFunc("/api/auth/sessions", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		id, err := s.resolveAuth(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if err.Error() == "database_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		sessions, err := s.ListSessions(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "sessions_list_failed"})
			return
		}
		photoOut := id.PhotoURL
		if photoOut == "" {
			for _, sessItem := range sessions {
				if strings.HasPrefix(sessItem.PhotoURL, "https://") {
					photoOut = sessItem.PhotoURL
					break
				}
			}
		}
		if photoOut == "" {
			photoOut = s.lookupStoredPhotoURL(r.Context(), id.UserKey)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       true,
			"email":    id.Email,
			"photoUrl": photoOut,
			"sessions": sessions,
		})
	})

	mux.HandleFunc("/api/auth/sessions/revoke", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		id, err := s.resolveAuth(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if err.Error() == "database_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4*1024)
		var req struct {
			SessionID       string `json:"sessionId"`
			RevokeAllOthers bool   `json:"revokeAllOthers"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
			return
		}
		isCallerTV := strings.EqualFold(id.CallerPlatform, "tv") ||
			strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Client-Platform")), "tv")
		targetID := strings.TrimSpace(req.SessionID)
		if isCallerTV && (req.RevokeAllOthers || (targetID != "" && targetID != id.SessionID)) {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"ok":    false,
				"error": "Remote logout is disabled on Smart TV. Use LofiQ Mobile or Desktop to manage other devices.",
			})
			return
		}
		modified, err := s.RevokeSessions(r.Context(), id, req.SessionID, req.RevokeAllOthers)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		s.syncHub.BroadcastSessionRevoked(id.UserKey, targetID, req.RevokeAllOthers, id.SessionID)
		s.syncHub.BroadcastSessionsChanged(id.UserKey, id.SessionID)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "revokedCount": modified})
	})

	mux.HandleFunc("/api/auth/qr/create", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		if !limiter.allow(clientIP(r), 20, 30_000) {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{"ok": false, "error": "rate_limit_exceeded"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4*1024)
		var req struct {
			DeviceID   string `json:"deviceId"`
			DeviceName string `json:"deviceName"`
			Platform   string `json:"platform"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		doc, err := s.CreateQRPairing(r.Context(), req.DeviceID, req.DeviceName, req.Platform)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "qr_create_failed"})
			return
		}
		qrPayload := fmt.Sprintf("LOFIQ-PAIR:%s:%s", doc.PairingID, doc.Code)
		writeJSON(w, http.StatusCreated, map[string]any{
			"ok":          true,
			"pairingId":   doc.PairingID,
			"code":        doc.Code,
			"qrPayload":   qrPayload,
			"expiresAtMs": doc.ExpiresAtMs,
		})
	})

	mux.HandleFunc("/api/auth/qr/status", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		out, err := s.GetQRStatus(r.Context(), r.URL.Query().Get("pairingId"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, out)
	})

	mux.HandleFunc("/api/auth/qr/approve", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
			return
		}
		id, err := s.resolveAuth(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if err.Error() == "database_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4*1024)
		var req struct {
			PairingID string `json:"pairingId"`
			Code      string `json:"code"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
			return
		}
		approvedDoc, err := s.ApproveQRPairing(r.Context(), id, req.PairingID, req.Code)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		s.syncHub.BroadcastSessionsChanged(id.UserKey, "")
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"deviceName": approvedDoc.DeviceName,
			"platform":   approvedDoc.Platform,
		})
	})

	mux.HandleFunc("/api/library/ws", func(w http.ResponseWriter, r *http.Request) {
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		s.syncHub.HandleWebSocket(w, r, s)
	})

	mux.HandleFunc("/api/library/sync", func(w http.ResponseWriter, r *http.Request) {
		applySyncCors(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !requireAppKey(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		id, err := s.resolveAuth(r.Context(), r)
		if err != nil {
			status := http.StatusUnauthorized
			if err.Error() == "database_unavailable" {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		if r.Method == http.MethodGet {
			lib, err := s.GetLibrary(r.Context(), id)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "library_read_failed"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "library": lib})
			return
		}
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(w, r.Body, 4*1024*1024)
			var incoming UserLibraryDoc
			if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
				return
			}
			merged, err := s.MergeAndSaveLibrary(r.Context(), id, incoming)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "library_sync_failed"})
				return
			}
			s.syncHub.BroadcastLibraryUpdated(id.UserKey, id.SessionID, merged)
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "library": merged})
			return
		}
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method_not_allowed"})
	})
}
