package stats_test

import (
	"github.com/convin/webhook-ingest/internal/stats"
	"sync"
	"testing"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

func TestCacheConcurrentRecord(t *testing.T) {
	c := stats.NewCache()

	const goroutines = 100
	const recordsPerGoroutine = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()

			for j := 0; j < recordsPerGoroutine; j++ {
				c.Record("acc_1", 10)
			}
		}()
	}

	wg.Wait()

	got := c.Get("acc_1")

	wantCount := int64(goroutines * recordsPerGoroutine)
	wantDuration := wantCount * 10

	if got.CallCount != wantCount || got.TotalDurationSec != wantDuration {
		t.Fatalf(
			"got %+v, want CallCount=%d TotalDurationSec=%d",
			got,
			wantCount,
			wantDuration,
		)
	}
}

func TestCacheLoad(t *testing.T) {
	c := stats.NewCache()

	c.Load(map[string]stats.AccountStats{
		"acc_1": {
			CallCount:        500,
			TotalDurationSec: 1200,
		},
		"acc_2": {
			CallCount:        100,
			TotalDurationSec: 300,
		},
	})

	got := c.Get("acc_1")

	if got.CallCount != 500 || got.TotalDurationSec != 1200 {
		t.Fatalf(
			"acc_1: got %+v, want CallCount=500 TotalDurationSec=1200",
			got,
		)
	}

	got = c.Get("acc_2")

	if got.CallCount != 100 || got.TotalDurationSec != 300 {
		t.Fatalf(
			"acc_2: got %+v, want CallCount=100 TotalDurationSec=300",
			got,
		)
	}
}
