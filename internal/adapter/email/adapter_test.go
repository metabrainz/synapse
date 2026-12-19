package email

import "testing"

func TestMessageID(t *testing.T) {
	for from, want := range map[string]string{
		"ListenBrainz <noreply@listenbrainz.org>": "<synapse.delivery.42@listenbrainz.org>",
		"noreply@metabrainz.org":                  "<synapse.delivery.42@metabrainz.org>",
	} {
		if got, err := messageID(from, 42); err != nil || got != want {
			t.Errorf("messageID(%q) = %q, %v; want %q", from, got, err, want)
		}
	}
	if _, err := messageID("not an address", 42); err == nil {
		t.Error("want an error for a from that isn't an address")
	}
}
