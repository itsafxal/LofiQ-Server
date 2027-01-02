package main

import "time"

type SyncReaction struct {
	ID          string `json:"id" bson:"id"`
	Emoji       string `json:"emoji" bson:"emoji"`
	TimestampMs int64  `json:"timestampMs" bson:"timestampMs"`
}

type RoomState struct {
	RoomCode            string         `json:"roomCode" bson:"_id"`
	RoomName            string         `json:"roomName" bson:"roomName"`
	HostID              string         `json:"hostId,omitempty" bson:"hostId"`
	HostTokenHash       string         `json:"-" bson:"hostTokenHash"`
	HostName            string         `json:"hostName" bson:"hostName"`
	Active              bool           `json:"active" bson:"active"`
	ListenerCount       int            `json:"listenerCount" bson:"listenerCount"`
	SongID              string         `json:"songId" bson:"songId"`
	SongTitle           string         `json:"songTitle" bson:"songTitle"`
	SongArtist          string         `json:"songArtist" bson:"songArtist"`
	SongAlbum           string         `json:"songAlbum" bson:"songAlbum"`
	SongArtworkUrl      string         `json:"songArtworkUrl" bson:"songArtworkUrl"`
	SongDurationSeconds int64          `json:"songDurationSeconds" bson:"songDurationSeconds"`
	SongProviderID      string         `json:"songProviderId" bson:"songProviderId"`
	IsPlaying           bool           `json:"isPlaying" bson:"isPlaying"`
	PositionMs          int64          `json:"positionMs" bson:"positionMs"`
	CreatedAtMs         int64          `json:"createdAtMs" bson:"createdAtMs"`
	ExpiresAtMs         int64          `json:"expiresAtMs" bson:"expiresAtMs"`
	ExpiresAt           time.Time      `json:"-" bson:"expiresAt"`
	LastUpdatedMs       int64          `json:"lastUpdatedMs" bson:"lastUpdatedMs"`
	RecentReactions     []SyncReaction `json:"recentReactions" bson:"recentReactions"`
}

type CreateRoomRequest struct {
	RoomName            string `json:"roomName"`
	HostID              string `json:"hostId"`
	HostName            string `json:"hostName"`
	SongID              string `json:"songId"`
	SongTitle           string `json:"songTitle"`
	SongArtist          string `json:"songArtist"`
	SongAlbum           string `json:"songAlbum"`
	SongArtworkUrl      string `json:"songArtworkUrl"`
	SongDurationSeconds int64  `json:"songDurationSeconds"`
	SongProviderID      string `json:"songProviderId"`
	IsPlaying           bool   `json:"isPlaying"`
	PositionMs          int64  `json:"positionMs"`
}

type CreateRoomResponse struct {
	RoomCode    string    `json:"roomCode"`
	HostToken   string    `json:"hostToken"`
	WsPath      string    `json:"wsPath"`
	Room        RoomState `json:"room"`
}

type LookupRoomResponse struct {
	Exists        bool   `json:"exists"`
	Active        bool   `json:"active"`
	RoomCode      string `json:"roomCode"`
	RoomName      string `json:"roomName,omitempty"`
	HostName      string `json:"hostName,omitempty"`
	ListenerCount int    `json:"listenerCount,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

type WsInboundMessage struct {
	Type                string `json:"type"`
	SongID              string `json:"songId,omitempty"`
	SongTitle           string `json:"songTitle,omitempty"`
	SongArtist          string `json:"songArtist,omitempty"`
	SongAlbum           string `json:"songAlbum,omitempty"`
	SongArtworkUrl      string `json:"songArtworkUrl,omitempty"`
	SongDurationSeconds int64  `json:"songDurationSeconds,omitempty"`
	SongProviderID      string `json:"songProviderId,omitempty"`
	IsPlaying           bool   `json:"isPlaying,omitempty"`
	PositionMs          int64  `json:"positionMs,omitempty"`
	LastUpdatedMs       int64  `json:"lastUpdatedMs,omitempty"`
	ClientTimeMs        int64  `json:"clientTimeMs,omitempty"`
	Emoji               string `json:"emoji,omitempty"`
	ReactionID          string `json:"reactionId,omitempty"`
}

type WsOutboundMessage struct {
	Type          string        `json:"type"`
	Room          *RoomState    `json:"room,omitempty"`
	Reaction      *SyncReaction `json:"reaction,omitempty"`
	ListenerCount *int          `json:"listenerCount,omitempty"`
	Reason        string        `json:"reason,omitempty"`
	ClientTimeMs  int64         `json:"clientTimeMs,omitempty"`
	ServerTimeMs  int64         `json:"serverTimeMs"`
}
