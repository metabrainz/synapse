package usereventsubs

import "testing"

func TestIsOn(t *testing.T) {
	on, off := &Subscription{IsEnabled: true}, &Subscription{IsEnabled: false}
	email := []string{"email"}
	for name, tc := range map[string]struct {
		row      *Subscription
		defaults []string
		want     bool
	}{
		"no row, no default":          {nil, nil, false},
		"no row, on by default":       {nil, email, true},
		"turned on, no default":       {on, nil, true},
		"turned off, on by default":   {off, email, false},
		"turned on, on by default":    {on, email, true},
		"default for another channel": {nil, []string{"webhook"}, false},
	} {
		if got := IsOn(tc.row, tc.defaults, "email"); got != tc.want {
			t.Errorf("%s: IsOn = %v, want %v", name, got, tc.want)
		}
	}
}
