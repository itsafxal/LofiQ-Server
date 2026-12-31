package main

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	firebaseAnalyticsProjectID = "sargamify-4e87c"
	analyticsOwnerEmail        = "itsafxal07@gmail.com"
	googleSecureTokenCertsURL  = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com"
	baselineVisitors           = int64(200)
	baselineDownloads          = int64(61)
)

var (
	analyticsAllowedHosts = map[string]bool{
		"www.lofiq.in":              true,
		"lofiq.in":                  true,
		"mybackuplofiq.netlify.app": true,
	}
	analyticsAllowedOrigins = map[string]bool{
		"https://www.lofiq.in":              true,
		"https://lofiq.in":                  true,
		"https://mybackuplofiq.netlify.app": true,
	}
	analyticsBotUAPattern = regexp.MustCompile(`(?i)(bot|crawler|spider|slurp|bingpreview|facebookexternalhit|whatsapp|telegrambot|discordbot|headlesschrome|phantomjs|lighthouse|pagespeed|gtmetrix|pingdom|uptimerobot|curl|wget|python-requests|undici|node-fetch|postman|insomnia|lofiq-android|verify_dual_deployments)`)
	safeClientTokenRegex  = regexp.MustCompile(`(?i)^[a-f0-9_-]{8,64}$`)
)

type AnalyticsTrackRequest struct {
	Type            string `json:"type"`
	Host            string `json:"host"`
	ClientToken     string `json:"clientToken"`
	VersionCode     int    `json:"versionCode"`
	VerifiedRequest bool   `json:"verifiedRequest"`
	ClickOnly       bool   `json:"clickOnly"`
}

type AnalyticsTrackResponse struct {
	OK           bool   `json:"ok"`
	Counted      bool   `json:"counted"`
	Deduplicated bool   `json:"deduplicated,omitempty"`
	DateKey      string `json:"dateKey,omitempty"`
	ReceiptID    string `json:"receiptId,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

type AnalyticsReceiptDoc struct {
	ReceiptID       string `bson:"_id" json:"receiptId"`
	Type            string `bson:"type" json:"type"`
	DateKey         string `bson:"dateKey" json:"dateKey"`
	DedupKey        string `bson:"dedupKey" json:"dedupKey"`
	Host            string `bson:"host" json:"host"`
	TimestampMs     int64  `bson:"timestampMs" json:"timestampMs"`
	VersionCode     int    `bson:"versionCode,omitempty" json:"versionCode,omitempty"`
	VerifiedRequest bool   `bson:"verifiedRequest" json:"verifiedRequest"`
}

type AnalyticsDailyDoc struct {
	DateKey       string `bson:"_id" json:"dateKey"`
	Visitors      int64  `bson:"visitors" json:"visitors"`
	Downloads     int64  `bson:"downloads" json:"downloads"`
	LastReceiptID string `bson:"lastReceiptId" json:"lastReceiptId"`
	UpdatedAtMs   int64  `bson:"updatedAtMs" json:"updatedAtMs"`
}

type AnalyticsSummaryDoc struct {
	ID                   string `bson:"_id" json:"id"`
	TotalVisitors        int64  `bson:"totalVisitors" json:"totalVisitors"`
	TotalDownloads       int64  `bson:"totalDownloads" json:"totalDownloads"`
	LastReceiptID        string `bson:"lastReceiptId" json:"lastReceiptId"`
	UpdatedAtMs          int64  `bson:"updatedAtMs" json:"updatedAtMs"`
	MigratedFromFirebase bool   `bson:"migratedFromFirebase,omitempty" json:"migratedFromFirebase,omitempty"`
	BaselineSeeded       bool   `bson:"baselineSeeded,omitempty" json:"baselineSeeded,omitempty"`
}

type AnalyticsDashboardResponse struct {
	OK            bool                  `json:"ok"`
	Summary       AnalyticsSummaryDoc   `json:"summary"`
	DailyDocs     []AnalyticsDailyDoc   `json:"dailyDocs"`
	TodayReceipts []AnalyticsReceiptDoc `json:"todayReceipts"`
}

type AnalyticsMigrateRequest struct {
	TotalVisitors  int64                 `json:"totalVisitors"`
	TotalDownloads int64                 `json:"totalDownloads"`
	LastReceiptID  string                `json:"lastReceiptId"`
	DailyDocs      []AnalyticsDailyDoc   `json:"dailyDocs"`
	Receipts       []AnalyticsReceiptDoc `json:"receipts"`
}

type AnalyticsService struct {
	store     *RoomStore
	certMu    sync.RWMutex
	certs     map[string]*rsa.PublicKey
	certsExp  time.Time
	inMemMu   sync.Mutex
	inMemRec  map[string]AnalyticsReceiptDoc
	inMemDay  map[string]AnalyticsDailyDoc
	inMemSum  AnalyticsSummaryDoc
}

func NewAnalyticsService(store *RoomStore) *AnalyticsService {
	svc := &AnalyticsService{
		store:    store,
		certs:    make(map[string]*rsa.PublicKey),
		inMemRec: make(map[string]AnalyticsReceiptDoc),
		inMemDay: make(map[string]AnalyticsDailyDoc),
		inMemSum: AnalyticsSummaryDoc{
			ID:                   "global",
			TotalVisitors:        baselineVisitors,
			TotalDownloads:       baselineDownloads,
			MigratedFromFirebase: true,
			BaselineSeeded:       true,
		},
	}
	return svc
}

// EnsureBaseline seeds the historical baseline (200 visitors / 61 downloads) idempotently once in MongoDB.
func (a *AnalyticsService) EnsureBaseline(ctx context.Context) error {
	sumCol := a.store.AnalyticsSummaryCol()
	if sumCol == nil {
		return nil
	}
	var existing AnalyticsSummaryDoc
	err := sumCol.FindOne(ctx, bson.M{"_id": "global"}).Decode(&existing)
	if err == nil && existing.BaselineSeeded {
		return nil
	}
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}

	nowMs := time.Now().UTC().UnixMilli()
	_, err = sumCol.UpdateOne(
		ctx,
		bson.M{"_id": "global"},
		bson.M{
			"$max": bson.M{
				"totalVisitors":  baselineVisitors,
				"totalDownloads": baselineDownloads,
				"updatedAtMs":    nowMs,
			},
			"$setOnInsert": bson.M{
				"lastReceiptId": "baseline_200_61",
			},
			"$set": bson.M{
				"migratedFromFirebase": true,
				"baselineSeeded":       true,
			},
		},
		options.Update().SetUpsert(true),
	)
	return err
}

func isAnalyticsAllowedOrigin(origin string) bool {
	if origin == "" {
		return false
	}
	return analyticsAllowedOrigins[strings.ToLower(strings.TrimSpace(origin))]
}

func normalizeAnalyticsHost(raw string) string {
	cleaned := strings.ToLower(strings.TrimSpace(raw))
	if analyticsAllowedHosts[cleaned] {
		return cleaned
	}
	return ""
}

func isAnalyticsBotUA(ua string) bool {
	trimmed := strings.TrimSpace(ua)
	if len(trimmed) < 12 {
		return true
	}
	return analyticsBotUAPattern.MatchString(trimmed)
}

func computeAnalyticsDedupKey(dateKey, ip, ua, clientToken string) string {
	normIP := strings.TrimSpace(ip)
	normUA := strings.ToLower(strings.TrimSpace(ua))
	if len(normUA) > 160 {
		normUA = normUA[:160]
	}
	safeTok := ""
	tokTrim := strings.TrimSpace(clientToken)
	if safeClientTokenRegex.MatchString(tokTrim) {
		safeTok = strings.ToLower(tokTrim)
	}

	var entropy string
	if normIP != "" {
		entropy = fmt.Sprintf("%s|%s|%s|lofiq-analytics-v1", dateKey, normIP, normUA)
	} else {
		if safeTok == "" {
			safeTok = "anon"
		}
		entropy = fmt.Sprintf("%s|%s|%s|lofiq-analytics-v1", dateKey, safeTok, normUA)
	}
	sum := sha256.Sum256([]byte(entropy))
	return hex.EncodeToString(sum[:])[:40]
}

func (a *AnalyticsService) TrackEvent(ctx context.Context, r *http.Request, req AnalyticsTrackRequest) AnalyticsTrackResponse {
	ua := r.Header.Get("X-Client-User-Agent")
	if ua == "" {
		ua = r.Header.Get("User-Agent")
	}
	if isAnalyticsBotUA(ua) {
		return AnalyticsTrackResponse{OK: true, Counted: false, Reason: "bot_or_automation"}
	}
	if req.Type != "visitor" && req.Type != "download" {
		return AnalyticsTrackResponse{OK: true, Counted: false, Reason: "unsupported_type"}
	}

	origin := r.Header.Get("Origin")
	host := normalizeAnalyticsHost(req.Host)
	if host == "" && origin != "" {
		if parsed, err := url.Parse(origin); err == nil {
			host = normalizeAnalyticsHost(parsed.Hostname())
		}
	}
	if host == "" {
		return AnalyticsTrackResponse{OK: true, Counted: false, Reason: "untrusted_host"}
	}

	if req.Type == "download" && (req.ClickOnly || !req.VerifiedRequest) {
		return AnalyticsTrackResponse{OK: true, Counted: false, Reason: "click_not_verified_download"}
	}

	versionCode := req.VersionCode
	if versionCode < 0 || versionCode > 1000000 {
		versionCode = 0
	}

	now := time.Now().UTC()
	dateKey := now.Format("2006-01-02")
	tsMs := now.UnixMilli()

	ip := strings.TrimSpace(r.Header.Get("X-Client-IP"))
	if ip == "" {
		ip = clientIP(r)
	}
	dedupKey := computeAnalyticsDedupKey(dateKey, ip, ua, req.ClientToken)
	prefix := "vis_"
	if req.Type == "download" {
		prefix = "dl_"
	}
	receiptID := fmt.Sprintf("%s_%s%s", dateKey, prefix, dedupKey)

	verifiedReq := req.VerifiedRequest
	if req.Type == "download" {
		verifiedReq = true
	}

	receipt := AnalyticsReceiptDoc{
		ReceiptID:       receiptID,
		Type:            req.Type,
		DateKey:         dateKey,
		DedupKey:        dedupKey,
		Host:            host,
		TimestampMs:     tsMs,
		VersionCode:     versionCode,
		VerifiedRequest: verifiedReq,
	}

	visitorDelta := int64(0)
	downloadDelta := int64(0)
	if req.Type == "visitor" {
		visitorDelta = 1
	} else {
		downloadDelta = 1
	}

	recCol := a.store.AnalyticsReceiptsCol()
	dayCol := a.store.AnalyticsDailyCol()
	sumCol := a.store.AnalyticsSummaryCol()
	if recCol == nil || dayCol == nil || sumCol == nil {
		a.inMemMu.Lock()
		defer a.inMemMu.Unlock()
		if _, exists := a.inMemRec[receiptID]; exists {
			return AnalyticsTrackResponse{OK: true, Counted: false, Deduplicated: true, DateKey: dateKey, ReceiptID: receiptID}
		}
		a.inMemRec[receiptID] = receipt
		d := a.inMemDay[dateKey]
		d.DateKey = dateKey
		d.Visitors += visitorDelta
		d.Downloads += downloadDelta
		d.LastReceiptID = receiptID
		d.UpdatedAtMs = tsMs
		a.inMemDay[dateKey] = d

		a.inMemSum.TotalVisitors += visitorDelta
		a.inMemSum.TotalDownloads += downloadDelta
		a.inMemSum.LastReceiptID = receiptID
		a.inMemSum.UpdatedAtMs = tsMs
		return AnalyticsTrackResponse{OK: true, Counted: true, Deduplicated: false, DateKey: dateKey, ReceiptID: receiptID}
	}

	if _, err := recCol.InsertOne(ctx, receipt); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return AnalyticsTrackResponse{
				OK:           true,
				Counted:      false,
				Deduplicated: true,
				DateKey:      dateKey,
				ReceiptID:    receiptID,
			}
		}
		return AnalyticsTrackResponse{OK: false, Counted: false, Reason: "db_insert_failed"}
	}

	_, _ = dayCol.UpdateOne(
		ctx,
		bson.M{"_id": dateKey},
		bson.M{
			"$inc": bson.M{
				"visitors":  visitorDelta,
				"downloads": downloadDelta,
			},
			"$set": bson.M{
				"lastReceiptId": receiptID,
				"updatedAtMs":   tsMs,
			},
		},
		options.Update().SetUpsert(true),
	)

	_, _ = sumCol.UpdateOne(
		ctx,
		bson.M{"_id": "global"},
		bson.M{
			"$inc": bson.M{
				"totalVisitors":  visitorDelta,
				"totalDownloads": downloadDelta,
			},
			"$set": bson.M{
				"lastReceiptId": receiptID,
				"updatedAtMs":   tsMs,
			},
		},
		options.Update().SetUpsert(true),
	)

	return AnalyticsTrackResponse{
		OK:           true,
		Counted:      true,
		Deduplicated: false,
		DateKey:      dateKey,
		ReceiptID:    receiptID,
	}
}

func (a *AnalyticsService) GetDashboard(ctx context.Context, rangeName string) (AnalyticsDashboardResponse, error) {
	now := time.Now().UTC()
	todayKey := now.Format("2006-01-02")

	resp := AnalyticsDashboardResponse{
		OK:            true,
		Summary:       AnalyticsSummaryDoc{ID: "global"},
		DailyDocs:     []AnalyticsDailyDoc{},
		TodayReceipts: []AnalyticsReceiptDoc{},
	}

	recCol := a.store.AnalyticsReceiptsCol()
	dayCol := a.store.AnalyticsDailyCol()
	sumCol := a.store.AnalyticsSummaryCol()
	if recCol == nil || dayCol == nil || sumCol == nil {
		a.inMemMu.Lock()
		defer a.inMemMu.Unlock()
		resp.Summary = a.inMemSum
		for _, d := range a.inMemDay {
			resp.DailyDocs = append(resp.DailyDocs, d)
		}
		for _, r := range a.inMemRec {
			if r.DateKey == todayKey {
				resp.TodayReceipts = append(resp.TodayReceipts, r)
			}
		}
		return resp, nil
	}

	var sumDoc AnalyticsSummaryDoc
	err := sumCol.FindOne(ctx, bson.M{"_id": "global"}).Decode(&sumDoc)
	if err == nil {
		resp.Summary = sumDoc
	} else if !errors.Is(err, mongo.ErrNoDocuments) {
		return resp, err
	}

	dayFilter := bson.M{}
	switch rangeName {
	case "today":
		dayFilter = bson.M{"_id": todayKey}
	case "7d":
		startKey := now.AddDate(0, 0, -6).Format("2006-01-02")
		dayFilter = bson.M{"_id": bson.M{"$gte": startKey}}
	case "30d":
		startKey := now.AddDate(0, 0, -29).Format("2006-01-02")
		dayFilter = bson.M{"_id": bson.M{"$gte": startKey}}
	default:
		dayFilter = bson.M{}
	}

	cur, err := dayCol.Find(ctx, dayFilter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return resp, err
	}
	defer cur.Close(ctx)
	if err := cur.All(ctx, &resp.DailyDocs); err != nil {
		return resp, err
	}

	if rangeName == "today" {
		rcur, err := recCol.Find(ctx, bson.M{"dateKey": todayKey})
		if err != nil {
			return resp, err
		}
		defer rcur.Close(ctx)
		if err := rcur.All(ctx, &resp.TodayReceipts); err != nil {
			return resp, err
		}
	}

	return resp, nil
}

func (a *AnalyticsService) MigrateFromFirebase(ctx context.Context, req AnalyticsMigrateRequest) (map[string]any, error) {
	nowMs := time.Now().UTC().UnixMilli()
	recCol := a.store.AnalyticsReceiptsCol()
	dayCol := a.store.AnalyticsDailyCol()
	sumCol := a.store.AnalyticsSummaryCol()
	if recCol == nil || dayCol == nil || sumCol == nil {
		return map[string]any{"ok": true, "alreadyMigrated": false}, nil
	}

	var existing AnalyticsSummaryDoc
	err := sumCol.FindOne(ctx, bson.M{"_id": "global"}).Decode(&existing)
	if err == nil && (existing.MigratedFromFirebase || existing.TotalVisitors > req.TotalVisitors && existing.TotalDownloads > req.TotalDownloads) {
		return map[string]any{"ok": true, "alreadyMigrated": true}, nil
	}

	mergedVisitors := req.TotalVisitors
	if existing.TotalVisitors > mergedVisitors {
		mergedVisitors = existing.TotalVisitors
	}
	mergedDownloads := req.TotalDownloads
	if existing.TotalDownloads > mergedDownloads {
		mergedDownloads = existing.TotalDownloads
	}

	for _, d := range req.DailyDocs {
		if d.DateKey == "" {
			continue
		}
		_, _ = dayCol.UpdateOne(
			ctx,
			bson.M{"_id": d.DateKey},
			bson.M{
				"$max": bson.M{
					"visitors":    d.Visitors,
					"downloads":   d.Downloads,
					"updatedAtMs": d.UpdatedAtMs,
				},
				"$setOnInsert": bson.M{
					"lastReceiptId": d.LastReceiptID,
				},
			},
			options.Update().SetUpsert(true),
		)
	}

	for _, r := range req.Receipts {
		if r.ReceiptID == "" {
			continue
		}
		_, _ = recCol.InsertOne(ctx, r)
	}

	lastID := req.LastReceiptID
	if existing.LastReceiptID != "" {
		lastID = existing.LastReceiptID
	}

	_, err = sumCol.UpdateOne(
		ctx,
		bson.M{"_id": "global"},
		bson.M{
			"$max": bson.M{
				"totalVisitors":  mergedVisitors,
				"totalDownloads": mergedDownloads,
				"updatedAtMs":    nowMs,
			},
			"$set": bson.M{
				"migratedFromFirebase": true,
				"lastReceiptId":        lastID,
			},
		},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"ok":             true,
		"totalVisitors":  mergedVisitors,
		"totalDownloads": mergedDownloads,
		"dailyMigrated":  len(req.DailyDocs),
	}, nil
}

func (a *AnalyticsService) getPublicKeyForKid(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	now := time.Now()
	a.certMu.RLock()
	if now.Before(a.certsExp) {
		if k, ok := a.certs[kid]; ok {
			a.certMu.RUnlock()
			return k, nil
		}
	}
	a.certMu.RUnlock()

	a.certMu.Lock()
	defer a.certMu.Unlock()
	if now.Before(a.certsExp) {
		if k, ok := a.certs[kid]; ok {
			return k, nil
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, googleSecureTokenCertsURL, nil)
	if err != nil {
		return nil, err
	}
	httpClient := &http.Client{Timeout: 8 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("certs fetch status %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return nil, err
	}

	var pemMap map[string]string
	if err := json.Unmarshal(raw, &pemMap); err != nil {
		return nil, err
	}

	parsed := make(map[string]*rsa.PublicKey, len(pemMap))
	for k, pemStr := range pemMap {
		block, _ := pem.Decode([]byte(pemStr))
		if block == nil {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		if pub, ok := cert.PublicKey.(*rsa.PublicKey); ok {
			parsed[k] = pub
		}
	}
	if len(parsed) == 0 {
		return nil, errors.New("no valid RSA certificates parsed")
	}

	maxAge := 30 * time.Minute
	cc := resp.Header.Get("Cache-Control")
	if idx := strings.Index(cc, "max-age="); idx != -1 {
		rest := cc[idx+8:]
		if comma := strings.IndexByte(rest, ','); comma != -1 {
			rest = rest[:comma]
		}
		if sec, err := strconv.Atoi(strings.TrimSpace(rest)); err == nil && sec > 60 {
			maxAge = time.Duration(sec) * time.Second
		}
	}

	a.certs = parsed
	a.certsExp = time.Now().Add(maxAge)

	key, ok := parsed[kid]
	if !ok {
		return nil, fmt.Errorf("unknown token key id %q", kid)
	}
	return key, nil
}

type verifiedFirebaseClaims struct {
	UID           string
	Email         string
	Name          string
	Picture       string
	EmailVerified bool
}

func (a *AnalyticsService) VerifyAnyFirebaseIDToken(ctx context.Context, rawToken string) (*verifiedFirebaseClaims, error) {
	parts := strings.Split(strings.TrimSpace(rawToken), ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed JWT")
	}

	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, errors.New("invalid JWT header")
	}
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return nil, errors.New("invalid JWT header json")
	}
	if hdr.Alg != "RS256" || hdr.Kid == "" {
		return nil, errors.New("unsupported JWT algorithm")
	}

	pubKey, err := a.getPublicKeyForKid(ctx, hdr.Kid)
	if err != nil {
		return nil, err
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, errors.New("invalid JWT signature encoding")
	}

	signingInput := parts[0] + "." + parts[1]
	digest := sha256.Sum256([]byte(signingInput))
	if err := rsa.VerifyPKCS1v15(pubKey, crypto.SHA256, digest[:], sigBytes); err != nil {
		return nil, errors.New("invalid JWT signature")
	}

	claimBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid JWT claims")
	}
	var claims struct {
		Aud           string `json:"aud"`
		Iss           string `json:"iss"`
		Sub           string `json:"sub"`
		Exp           int64  `json:"exp"`
		Iat           int64  `json:"iat"`
		Email         string `json:"email"`
		Name          string `json:"name"`
		Picture       string `json:"picture"`
		EmailVerified bool   `json:"email_verified"`
	}
	if err := json.Unmarshal(claimBytes, &claims); err != nil {
		return nil, errors.New("invalid JWT claims json")
	}

	nowSec := time.Now().Unix()
	expectedIss := "https://securetoken.google.com/" + firebaseAnalyticsProjectID
	if claims.Aud != firebaseAnalyticsProjectID || claims.Iss != expectedIss || claims.Sub == "" {
		return nil, errors.New("invalid Firebase project claims")
	}
	if claims.Exp <= nowSec-30 || claims.Iat > nowSec+120 {
		return nil, errors.New("expired or future token")
	}

	return &verifiedFirebaseClaims{
		UID:           claims.Sub,
		Email:         strings.TrimSpace(claims.Email),
		Name:          strings.TrimSpace(claims.Name),
		Picture:       strings.TrimSpace(claims.Picture),
		EmailVerified: claims.EmailVerified,
	}, nil
}

func (a *AnalyticsService) VerifyOwnerBearer(ctx context.Context, authHeader string) (string, error) {
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return "", errors.New("missing bearer token")
	}
	rawToken := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	claims, err := a.VerifyAnyFirebaseIDToken(ctx, rawToken)
	if err != nil {
		return "", err
	}
	if !claims.EmailVerified || !strings.EqualFold(claims.Email, analyticsOwnerEmail) {
		return "", errors.New("unauthorized owner email")
	}

	return claims.Email, nil
}
