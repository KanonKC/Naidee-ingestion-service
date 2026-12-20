// Package runlog persists pipeline run log lines to pipeline_run_logs.
package runlog

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	bufferSize    = 2000
	flushEvery    = time.Second
	flushBatch    = 200
	writeTimeout  = 10 * time.Second
	maxDataBytes  = 16 * 1024
	maxErrorBytes = 4 * 1024
)

// Writer buffers run log lines and inserts them in batches from one goroutine.
// Logging must never slow a run down or fail it, so a full buffer drops lines
// (counted, and reported on the next flush) instead of blocking.
type Writer struct {
	db      *pgxpool.Pool
	entries chan logging.RunLogEntry
	dropped int64
	mu      sync.Mutex
	done    chan struct{}
}

func NewWriter(db *pgxpool.Pool) *Writer {
	return &Writer{
		db:      db,
		entries: make(chan logging.RunLogEntry, bufferSize),
		done:    make(chan struct{}),
	}
}

// Sink is what logging.SetRunLogSink takes.
func (w *Writer) Sink(entry logging.RunLogEntry) {
	select {
	case w.entries <- entry:
	default:
		w.mu.Lock()
		w.dropped++
		w.mu.Unlock()
	}
}

// Start runs the flush loop until ctx is cancelled, then flushes what is left.
// Wait on Done() during shutdown.
func (w *Writer) Start(ctx context.Context) {
	go func() {
		defer close(w.done)
		ticker := time.NewTicker(flushEvery)
		defer ticker.Stop()

		batch := make([]logging.RunLogEntry, 0, flushBatch)
		for {
			select {
			case entry := <-w.entries:
				batch = append(batch, entry)
				if len(batch) >= flushBatch {
					w.flush(batch)
					batch = batch[:0]
				}
			case <-ticker.C:
				if len(batch) > 0 {
					w.flush(batch)
					batch = batch[:0]
				}
			case <-ctx.Done():
				for {
					select {
					case entry := <-w.entries:
						batch = append(batch, entry)
					default:
						if len(batch) > 0 {
							w.flush(batch)
						}
						return
					}
				}
			}
		}
	}()
}

// Done is closed once the final flush after shutdown has finished.
func (w *Writer) Done() <-chan struct{} { return w.done }

func (w *Writer) flush(batch []logging.RunLogEntry) {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()

	const query = `
		INSERT INTO pipeline_run_logs (step, run_id, at, level, context, message, data, error)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`

	pgBatch := &pgx.Batch{}
	for _, entry := range batch {
		pgBatch.Queue(query, entry.Step, entry.RunID, entry.At, entry.Level, entry.Context,
			entry.Message, encodeData(entry.Data), truncate(entry.Error, maxErrorBytes))
	}

	w.mu.Lock()
	dropped := w.dropped
	w.dropped = 0
	w.mu.Unlock()

	// A log write failure is printed to stdout only. Going through TLogger
	// with a run_id would feed the failure straight back into this writer.
	if err := w.db.SendBatch(ctx, pgBatch).Close(); err != nil {
		fmt.Printf("{\"level\":\"ERROR\",\"msg\":\"Failed to write pipeline_run_logs\",\"lines\":%d,\"error\":%q}\n", len(batch), err.Error())
	}
	if dropped > 0 {
		fmt.Printf("{\"level\":\"WARN\",\"msg\":\"pipeline_run_logs buffer full, lines dropped\",\"dropped\":%d}\n", dropped)
	}
}

func encodeData(data any) *string {
	if data == nil {
		return nil
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		fallback, _ := json.Marshal(map[string]string{"unencodable": fmt.Sprintf("%v", data)})
		encoded = fallback
	}
	if len(encoded) > maxDataBytes {
		fallback, _ := json.Marshal(map[string]string{"truncated": string(encoded[:maxDataBytes])})
		encoded = fallback
	}
	value := string(encoded)
	return &value
}

func truncate(value string, limit int) *string {
	if value == "" {
		return nil
	}
	if len(value) > limit {
		value = value[:limit]
	}
	return &value
}
