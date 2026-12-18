package config

import (
	"testing"
	"time"
)

func TestParseOptionalSeconds(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"", 0},
		{"off", 0},
		{"OFF", 0},
		{"0", 0},
		{"-5", 0},
		{"45", 45 * time.Second},
		{" 30 ", 30 * time.Second},
		{"45s", 45 * time.Second},
		{"1m", time.Minute},
		{"1500ms", 1500 * time.Millisecond},
		{"-10s", 0},
		{"invalid", 0},
	}
	for _, tc := range cases {
		if got := ParseOptionalSeconds(tc.in); got != tc.want {
			t.Errorf("ParseOptionalSeconds(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
