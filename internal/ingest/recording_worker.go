package ingest

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
)

type RecordingWorker struct {
	store *store.Store
	log   *slog.Logger

	wg sync.WaitGroup
}

func NewRecordingWorker(
	s *store.Store,
	log *slog.Logger,
) *RecordingWorker {
	return &RecordingWorker{
		store: s,
		log:   log,
	}
}

func (w *RecordingWorker) Start(ctx context.Context) {
	w.wg.Add(1)

	go func() {
		defer w.wg.Done()

		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				w.processPending(ctx)
			}
		}
	}()
}

func (w *RecordingWorker) Wait() {
	w.wg.Wait()
}

func (w *RecordingWorker) processPending(ctx context.Context) {
	recordings, err := w.store.PendingRecordings(ctx)
	if err != nil {
		w.log.Error("failed to load pending recordings", "error", err)
		return
	}

	for _, rec := range recordings {
		if err := w.processRecording(ctx, rec); err != nil {
			w.log.Error(
				"failed to process recording",
				"call_id", rec.CallID,
				"error", err,
			)
		}
	}
}

func (w *RecordingWorker) processRecording(
	ctx context.Context,
	rec store.PendingRecording,
) error {
	// Simulate downloading/transcoding.
	select {
	case <-time.After(recordingWork):
	case <-ctx.Done():
		return ctx.Err()
	}

	return w.store.MarkRecordingProcessed(ctx, rec.CallID)
}
