package imitator

import "testing"

func TestWatchQueueSize(t *testing.T) {
	for _, test := range []struct{ rows, want int }{{0, 100}, {8091, 8191}, {8092, 8192}, {8093, 8192}} {
		if got := watchQueueSize(test.rows); got != test.want {
			t.Errorf("watchQueueSize(%d) = %d, want %d", test.rows, got, test.want)
		}
	}
}
