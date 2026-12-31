package main

import (
	"context"
	"errors"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

type RoomStore struct {
	client *mongo.Client
	db     *mongo.Database
	col    *mongo.Collection
}

func NewRoomStore(ctx context.Context, mongoURI, dbName string) (*RoomStore, error) {
	if mongoURI == "" {
		log.Println("[STORE] MONGODB_URI not set; running in pure in-memory mode")
		return &RoomStore{}, nil
	}

	opts := options.Client().
		ApplyURI(mongoURI).
		SetMaxPoolSize(15).
		SetMinPoolSize(1).
		SetServerSelectionTimeout(6 * time.Second)

	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}

	if dbName == "" {
		dbName = "lofiq_sync"
	}
	db := client.Database(dbName)
	col := db.Collection("listen_together_rooms")

	// Auto-expire finished or abandoned rooms after expiresAt via MongoDB TTL index (0 app overhead).
	idxModel := mongo.IndexModel{
		Keys:    bson.D{{Key: "expiresAt", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(0).SetName("expires_at_ttl"),
	}
	if _, err := col.Indexes().CreateOne(ctx, idxModel); err != nil {
		log.Printf("[STORE] TTL index warning: %v", err)
	}

	receiptsIdx := mongo.IndexModel{
		Keys:    bson.D{{Key: "dateKey", Value: 1}},
		Options: options.Index().SetName("analytics_receipt_date_idx"),
	}
	if _, err := db.Collection("site_analytics_receipts").Indexes().CreateOne(ctx, receiptsIdx); err != nil {
		log.Printf("[STORE] Analytics index warning: %v", err)
	}

	sessUserIdx := mongo.IndexModel{
		Keys:    bson.D{{Key: "userKey", Value: 1}, {Key: "revoked", Value: 1}},
		Options: options.Index().SetName("account_sessions_user_idx"),
	}
	sessTokIdx := mongo.IndexModel{
		Keys:    bson.D{{Key: "tokenHash", Value: 1}},
		Options: options.Index().SetName("account_sessions_token_idx"),
	}
	_, _ = db.Collection("account_sessions").Indexes().CreateMany(ctx, []mongo.IndexModel{sessUserIdx, sessTokIdx})

	qrTTLIdx := mongo.IndexModel{
		Keys:    bson.D{{Key: "expiresAt", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(0).SetName("qr_pairings_ttl_idx"),
	}
	_, _ = db.Collection("qr_pairings").Indexes().CreateOne(ctx, qrTTLIdx)

	// Clean up any leftover closed rooms from previous server runs so only live rooms remain.
	_, _ = col.DeleteMany(ctx, bson.M{"active": false})

	log.Printf("[STORE] Connected to MongoDB (%s.listen_together_rooms + analytics + sync)", dbName)
	return &RoomStore{client: client, db: db, col: col}, nil
}

func (s *RoomStore) AnalyticsReceiptsCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("site_analytics_receipts")
}

func (s *RoomStore) AnalyticsDailyCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("site_analytics_daily")
}

func (s *RoomStore) AnalyticsSummaryCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("site_analytics_summary")
}

func (s *RoomStore) AccountSessionsCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("account_sessions")
}

func (s *RoomStore) QrPairingsCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("qr_pairings")
}

func (s *RoomStore) UserLibrariesCol() *mongo.Collection {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Collection("user_libraries")
}

func (s *RoomStore) IsMongoConnected() bool {
	return s != nil && s.col != nil
}

func (s *RoomStore) Close(ctx context.Context) {
	if s != nil && s.client != nil {
		_ = s.client.Disconnect(ctx)
	}
}

func (s *RoomStore) SaveRoom(ctx context.Context, room *RoomState) error {
	if !s.IsMongoConnected() {
		return nil
	}
	_, err := s.col.ReplaceOne(
		ctx,
		bson.M{"_id": room.RoomCode},
		room,
		options.Replace().SetUpsert(true),
	)
	return err
}

func (s *RoomStore) GetRoom(ctx context.Context, roomCode string) (*RoomState, error) {
	if !s.IsMongoConnected() {
		return nil, nil
	}
	var room RoomState
	err := s.col.FindOne(ctx, bson.M{"_id": roomCode}).Decode(&room)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, err
	}
	return &room, nil
}

func (s *RoomStore) UpdatePlaybackSnapshot(ctx context.Context, room *RoomState) error {
	if !s.IsMongoConnected() {
		return nil
	}
	_, err := s.col.UpdateOne(
		ctx,
		bson.M{"_id": room.RoomCode},
		bson.M{
			"$set": bson.M{
				"songId":              room.SongID,
				"songTitle":           room.SongTitle,
				"songArtist":          room.SongArtist,
				"songAlbum":           room.SongAlbum,
				"songArtworkUrl":      room.SongArtworkUrl,
				"songDurationSeconds": room.SongDurationSeconds,
				"songProviderId":      room.SongProviderID,
				"isPlaying":           room.IsPlaying,
				"positionMs":          room.PositionMs,
				"lastUpdatedMs":       room.LastUpdatedMs,
				"listenerCount":       room.ListenerCount,
				"active":              room.Active,
			},
		},
	)
	return err
}

func (s *RoomStore) MarkRoomInactive(ctx context.Context, roomCode string) error {
	return s.DeleteRoom(ctx, roomCode)
}

func (s *RoomStore) DeleteRoom(ctx context.Context, roomCode string) error {
	if !s.IsMongoConnected() {
		return nil
	}
	_, err := s.col.DeleteOne(ctx, bson.M{"_id": roomCode})
	return err
}
