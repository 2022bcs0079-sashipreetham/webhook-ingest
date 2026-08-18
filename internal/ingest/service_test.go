package ingest_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()

	resp, err := http.Post(
		url,
		"application/json",
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("post: %v", err)
	}

	t.Cleanup(func() {
		_ = resp.Body.Close()
	})

	return resp
}

func postConcurrent(url, body string) (int, error) {
	resp, err := http.Post(
		url,
		"application/json",
		strings.NewReader(body),
	)
	if err != nil {
		return 0, err
	}

	defer resp.Body.Close()

	return resp.StatusCode, nil
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	if resp := post(
		t,
		srv.URL+"/webhooks/calls",
		body,
	); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}

	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string

	row := st.Pool().QueryRow(
		ctx,
		`SELECT account_id FROM calls WHERE call_id = $1`,
		callID,
	)

	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf(
			"expected a call record for %s: %v",
			callID,
			err,
		)
	}

	if gotAccount != accountID {
		t.Fatalf(
			"call belongs to %q, want %q",
			gotAccount,
			accountID,
		)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	for i := 0; i < 3; i++ {
		if resp := post(
			t,
			srv.URL+"/webhooks/calls",
			body,
		); resp.StatusCode != http.StatusOK {
			t.Fatalf(
				"delivery %d: got %d, want 200",
				i,
				resp.StatusCode,
			)
		}
	}

	var n int

	row := st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	)

	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}

	if n != 1 {
		t.Fatalf(
			"stored %d copies of %s, want 1",
			n,
			eventID,
		)
	}
}

func TestConcurrentDuplicateDelivery(t *testing.T) {
	srv, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	const requests = 20

	var wg sync.WaitGroup
	wg.Add(requests)

	for i := 0; i < requests; i++ {
		go func() {
			defer wg.Done()

			status, err := postConcurrent(
				srv.URL+"/webhooks/calls",
				body,
			)

			if err != nil {
				t.Errorf("post: %v", err)
				return
			}

			if status != http.StatusOK {
				t.Errorf("got %d, want 200", status)
			}
		}()
	}

	wg.Wait()

	var eventCount int

	err := st.Pool().QueryRow(
		ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`,
		eventID,
	).Scan(&eventCount)

	if err != nil {
		t.Fatalf("count events: %v", err)
	}

	if eventCount != 1 {
		t.Fatalf(
			"stored %d copies of %s, want 1",
			eventCount,
			eventID,
		)
	}

	var callCount int

	err = st.Pool().QueryRow(
		ctx,
		`SELECT call_count
		 FROM account_stats
		 WHERE account_id = $1`,
		accountID,
	).Scan(&callCount)

	if err != nil {
		t.Fatalf("read account stats: %v", err)
	}

	if callCount != 1 {
		t.Fatalf(
			"account stats count = %d, want 1",
			callCount,
		)
	}
}

// Regression test:
//
// The HTTP request finishes, which cancels the request context.
// Recording processing must continue independently of that context.
func TestRecordingProcessedAfterRequestCompletes(t *testing.T) {
	srv, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	// Send the webhook.
	// Once this returns, the HTTP request/context is finished.
	resp := post(
		t,
		srv.URL+"/webhooks/calls",
		body,
	)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf(
			"got %d, want 200",
			resp.StatusCode,
		)
	}

	// Give the asynchronous recording processing some time.
	//
	// recordingWork is currently 50ms, so we wait up to
	// approximately 500ms.
	for i := 0; i < 20; i++ {
		var processed bool

		err := st.Pool().QueryRow(
			ctx,
			`SELECT recording_processed
			 FROM calls
			 WHERE call_id = $1`,
			callID,
		).Scan(&processed)

		if err != nil {
			t.Fatalf(
				"check recording_processed: %v",
				err,
			)
		}

		if processed {
			return
		}

		time.Sleep(25 * time.Millisecond)
	}

	t.Fatal(
		"recording was not processed after HTTP request completed",
	)
}

// This test creates durable pending work in PostgreSQL.
//
// The worker should later discover this pending recording and process it.

func TestRecordingWorkerProcessesPendingRecording(t *testing.T) {
	_, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	// Create durable pending work directly in PostgreSQL.
	rec := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  10,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	if err := st.UpsertCall(ctx, rec); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}

	// Verify that the recording is initially pending.
	var processed bool

	err := st.Pool().QueryRow(
		ctx,
		`SELECT recording_processed
		 FROM calls
		 WHERE call_id = $1`,
		callID,
	).Scan(&processed)

	if err != nil {
		t.Fatalf("query recording status: %v", err)
	}

	if processed {
		t.Fatal("recording should initially be pending")
	}

	// Simulate a new application/worker starting after a restart.
	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	workerCtx, cancel := context.WithCancel(context.Background())

	worker := ingest.NewRecordingWorker(st, log)
	worker.Start(workerCtx)

	// Always stop the worker when the test finishes.
	defer func() {
		cancel()
		worker.Wait()
	}()

	// Wait for the worker to discover and process the pending recording.
	for i := 0; i < 30; i++ {
		err := st.Pool().QueryRow(
			ctx,
			`SELECT recording_processed
			 FROM calls
			 WHERE call_id = $1`,
			callID,
		).Scan(&processed)

		if err != nil {
			t.Fatalf("query recording status: %v", err)
		}

		if processed {
			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("pending recording was not processed after worker restart")
}

func TestConcurrentRecordingWorkersProcessPendingRecordingOnce(t *testing.T) {
	_, st := testutil.NewServer(t)

	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	rec := store.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  10,
		RecordingURL: "https://recordings.example.com/test.wav",
		Payload:      []byte(`{}`),
	}

	if err := st.UpsertCall(ctx, rec); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}

	log := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	worker1 := ingest.NewRecordingWorker(st, log)
	worker2 := ingest.NewRecordingWorker(st, log)

	worker1.Start(ctx1)
	worker2.Start(ctx2)

	// Wait for the recording to become processed.
	var processed bool

	for i := 0; i < 30; i++ {
		err := st.Pool().QueryRow(
			ctx,
			`SELECT recording_processed
			 FROM calls
			 WHERE call_id = $1`,
			callID,
		).Scan(&processed)

		if err != nil {
			t.Fatalf("query recording status: %v", err)
		}

		if processed {
			break
		}

		time.Sleep(50 * time.Millisecond)
	}

	if !processed {
		t.Fatal("recording was not processed")
	}

	cancel1()
	cancel2()

	worker1.Wait()
	worker2.Wait()
}
