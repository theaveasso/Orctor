package retry

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	const base, max = time.Second, 30 * time.Second

	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: 1 * time.Second},
		{attempt: 2, want: 2 * time.Second},
		{attempt: 3, want: 4 * time.Second},
		{attempt: 5, want: 16 * time.Second},
		{attempt: 6, want: 30 * time.Second},
		{attempt: 100, want: 30 * time.Second},
		{attempt: 0, want: 1 * time.Second},
		{attempt: -1, want: 1 * time.Second},
	}

	for _, tt := range tests {
		if got := Backoff(tt.attempt, base, max); got != tt.want {
			t.Errorf("Backoff(%d) = %s, want %s", tt.attempt, got, tt.want)
		}
	}
}

func TestJitter(t *testing.T) {
	d := 10 * time.Second

	tests := []struct {
		name string
		rnd  float64
		want time.Duration
	}{
		{"lowest", 0.0, 0},
		{"middle", 0.5, 5 * time.Second},
		{"almost 1", 0.9, 9 * time.Second},
	}

	for _, tt := range tests {
		got := Jitter(d, func() float64 { return tt.rnd })
		if got != tt.want {
			t.Errorf("%s: Jitter(%s, %v) = %s, want %s", tt.name, d, tt.rnd, got, tt.want)
		}
	}
}
