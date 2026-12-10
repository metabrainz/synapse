package eventview

import "encoding/json"

type View struct {
	Actor     Actor      `json:"actor"`
	Recording *Recording `json:"recording,omitempty"`
	Entity    *Entity    `json:"entity,omitempty"`
	Review    *Review    `json:"review,omitempty"`
	Message   string     `json:"message,omitempty"`
}

type Actor struct {
	Username string `json:"username"`
	URL      string `json:"url"`
}

type Recording struct {
	MBID        string `json:"mbid,omitempty"`
	Name        string `json:"name"`
	ArtistName  string `json:"artist_name"`
	ReleaseName string `json:"release_name,omitempty"`
	URL         string `json:"url,omitempty"`
	AlbumArtURL string `json:"album_art_url,omitempty"`
}

type Review struct {
	ID string `json:"id"`
}

// Entity is any MusicBrainz entity, e.g. what a review is about.
type Entity struct {
	Type string `json:"type"`
	MBID string `json:"mbid,omitempty"`
	Name string `json:"name"`
	URL  string `json:"url,omitempty"`
}

// Extract unmarshals a schema-validated payload into a View.
// Safe to call without per-event-type switching because ingest
// already validated the payload against the event's JSON schema.
func Extract(payload json.RawMessage) (View, error) {
	var v View
	err := json.Unmarshal(payload, &v)
	return v, err
}
