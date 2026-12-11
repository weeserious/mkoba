// Package projector reads transfer events from Kafka and keeps the activity
// feed and daily totals up to date.
//
// Kafka may hand the same event over twice (a relay retry, a consumer
// restart before committing offsets). Each event is recorded in
// processed_events in the same transaction as its effects, so a repeat
// changes nothing. At-least-once delivery plus that check gives the effect
// of exactly once.
package projector

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/weeserious/mkoba/internal/events"
	"github.com/weeserious/mkoba/internal/telemetry"
)

var processed = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "mkoba_projector_events_total", Help: "Events handled by the projector, by outcome."},
	[]string{"outcome"}) // applied | duplicate | bad

func init() { prometheus.MustRegister(processed) }

type Projector struct {
	Pool  *pgxpool.Pool
	Kafka *kgo.Client // consumer group client, auto-commit off
	Log   *slog.Logger
}

func (p *Projector) Run(ctx context.Context) error {
	for {
		fetches := p.Kafka.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, part int32, err error) {
			p.Log.Error("fetch", "topic", topic, "partition", part, "err", err)
		})
		fetches.EachRecord(func(rec *kgo.Record) {
			// Retry the same record until it applies. Moving on would let a
			// later offset commit skip it, and the event would be lost.
			for wait := 200 * time.Millisecond; ctx.Err() == nil; wait = min(wait*2, 10*time.Second) {
				err := p.handle(ctx, rec)
				if err == nil {
					return
				}
				p.Log.Error("applying event, will retry", "offset", rec.Offset, "err", err, "in", wait)
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
		})
		if ctx.Err() != nil {
			return nil
		}
		// Offsets only after the database commit: crash in between means a
		// redelivery, never a lost event.
		if err := p.Kafka.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			p.Log.Error("committing offsets", "err", err)
		}
		p.Kafka.AllowRebalance()
	}
}

func (p *Projector) handle(ctx context.Context, rec *kgo.Record) error {
	hdr := map[string]string{}
	for _, h := range rec.Headers {
		hdr[h.Key] = string(h.Value)
	}
	ctx, span := telemetry.Tracer().Start(telemetry.Extract(ctx, hdr), "projector.apply",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.Int64("messaging.kafka.offset", rec.Offset)))
	defer span.End()

	var ev events.TransferCompleted
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		// A message we can't read will never become readable. Log it and
		// move on rather than blocking the partition forever.
		processed.WithLabelValues("bad").Inc()
		span.SetStatus(codes.Error, "unreadable event")
		p.Log.Error("unreadable event, skipping", "offset", rec.Offset, "err", err)
		return nil
	}
	span.SetAttributes(attribute.String("event_id", ev.EventID.String()),
		attribute.String("transfer_id", ev.TransferID.String()))

	applied, err := p.apply(ctx, ev)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	outcome := "applied"
	if !applied {
		outcome = "duplicate"
	}
	span.SetAttributes(attribute.String("outcome", outcome))
	processed.WithLabelValues(outcome).Inc()
	return nil
}

func (p *Projector) apply(ctx context.Context, ev events.TransferCompleted) (bool, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, ev.EventID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil // seen it
	}

	b := &pgx.Batch{}
	b.Queue(`INSERT INTO activity (account_id, transfer_id, direction, amount, counterparty, balance_after, at)
		VALUES ($1, $2, 'out', $3, $4, $5, $6), ($4, $2, 'in', $3, $1, $7, $6)`,
		ev.From, ev.TransferID, ev.Amount, ev.To, ev.FromBalance, ev.At, ev.ToBalance)
	b.Queue(`INSERT INTO daily_totals (account_id, day, money_out, transfers) VALUES ($1, ($2 AT TIME ZONE 'Africa/Nairobi')::date, $3, 1)
		ON CONFLICT (account_id, day) DO UPDATE SET money_out = daily_totals.money_out + EXCLUDED.money_out, transfers = daily_totals.transfers + 1`,
		ev.From, ev.At, ev.Amount)
	b.Queue(`INSERT INTO daily_totals (account_id, day, money_in, transfers) VALUES ($1, ($2 AT TIME ZONE 'Africa/Nairobi')::date, $3, 1)
		ON CONFLICT (account_id, day) DO UPDATE SET money_in = daily_totals.money_in + EXCLUDED.money_in, transfers = daily_totals.transfers + 1`,
		ev.To, ev.At, ev.Amount)
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
