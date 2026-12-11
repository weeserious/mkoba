// Package relay ships outbox rows to Kafka.
//
// Delivery is at least once: if the process dies after Kafka accepted a batch
// but before the rows were marked published, they go again on restart. The
// consumer is built to shrug that off.
package relay

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/weeserious/mkoba/internal/telemetry"
)

var (
	published = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "mkoba_relay_published_total", Help: "Outbox events published to Kafka."})
	pending = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mkoba_outbox_pending", Help: "Outbox rows not yet published."})
	lag = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mkoba_outbox_oldest_pending_seconds", Help: "Age of the oldest unpublished outbox row."})
)

func init() { prometheus.MustRegister(published, pending, lag) }

type Relay struct {
	Pool      *pgxpool.Pool
	Kafka     *kgo.Client
	Log       *slog.Logger
	BatchSize int
	// Poll is the fallback when no NOTIFY arrives.
	Poll time.Duration
}

func (r *Relay) Run(ctx context.Context) error {
	wake := make(chan struct{}, 1)
	go r.listen(ctx, wake)
	go r.watchLag(ctx)

	for {
		n, err := r.publishBatch(ctx)
		if err != nil && ctx.Err() == nil {
			r.Log.Error("publishing batch", "err", err)
			n = 0
			sleep(ctx, time.Second) // Kafka or Postgres down: back off, keep the rows
		}
		if ctx.Err() != nil {
			return nil
		}
		if n == r.BatchSize {
			continue // more waiting; don't sleep
		}
		select {
		case <-ctx.Done():
			return nil
		case <-wake:
		case <-time.After(r.Poll):
		}
	}
}

type row struct {
	id      int64
	topic   string
	key     string
	payload []byte
	headers map[string]string
}

// publishBatch takes a batch with FOR UPDATE SKIP LOCKED, so several relays
// can run side by side without sending the same row twice at the same time.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, topic, key, payload, headers FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1
		FOR UPDATE SKIP LOCKED`, r.BatchSize)
	if err != nil {
		return 0, err
	}
	var batch []row
	for rows.Next() {
		var x row
		var hdr []byte
		if err := rows.Scan(&x.id, &x.topic, &x.key, &x.payload, &hdr); err != nil {
			rows.Close()
			return 0, err
		}
		_ = json.Unmarshal(hdr, &x.headers)
		batch = append(batch, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(batch) == 0 {
		return 0, err
	}

	records := make([]*kgo.Record, len(batch))
	spans := make([]trace.Span, len(batch))
	ids := make([]int64, len(batch))
	for i, x := range batch {
		// Continue the trace that started at the API call.
		pctx := telemetry.Extract(ctx, x.headers)
		sctx, span := telemetry.Tracer().Start(pctx, "outbox.publish",
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(attribute.String("messaging.destination.name", x.topic),
				attribute.Int64("outbox.id", x.id)))
		spans[i] = span
		rec := &kgo.Record{Topic: x.topic, Key: []byte(x.key), Value: x.payload, Context: sctx}
		for k, v := range telemetry.Inject(sctx) {
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		records[i] = rec
		ids[i] = x.id
	}

	results := r.Kafka.ProduceSync(ctx, records...)
	for i, res := range results {
		if res.Err != nil {
			spans[i].RecordError(res.Err)
			spans[i].SetStatus(codes.Error, res.Err.Error())
		}
		spans[i].End()
	}
	if err := results.FirstErr(); err != nil {
		return 0, err // roll back: nothing marked, all retried
	}

	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	published.Add(float64(len(batch)))
	return len(batch), nil
}

// listen turns Postgres NOTIFYs into wake-ups. If the connection drops it
// reconnects; meanwhile the poll timer keeps things moving.
func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		conn, err := r.Pool.Acquire(ctx)
		if err != nil {
			sleep(ctx, time.Second)
			continue
		}
		if _, err := conn.Exec(ctx, "LISTEN outbox"); err != nil {
			conn.Release()
			sleep(ctx, time.Second)
			continue
		}
		for {
			if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
				break
			}
			select {
			case wake <- struct{}{}:
			default: // already pending
			}
		}
		conn.Release()
	}
}

func (r *Relay) watchLag(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		var n int
		var age float64
		if err := r.Pool.QueryRow(ctx, `
			SELECT COUNT(*), COALESCE(EXTRACT(EPOCH FROM now() - MIN(created_at)), 0)
			FROM outbox WHERE published_at IS NULL`).Scan(&n, &age); err == nil {
			pending.Set(float64(n))
			lag.Set(age)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
