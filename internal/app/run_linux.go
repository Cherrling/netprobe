// Package app owns probe/storage lifecycle and the overall drain deadline.
package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/engine"
	"netprobe/internal/storage"
)

type Stats struct {
	Engine                             engine.Stats
	Storage                            storage.Stats
	UnconsumedRecords, UnconsumedSlots uint64
}

func Run(ctx context.Context, cfg *config.Config, logger *slog.Logger) (stats Stats, retErr error) {
	if logger == nil {
		logger = slog.Default()
	}
	pipeline, err := storage.New(cfg.Settings, logger)
	if err != nil {
		return stats, err
	}
	engineCtx, stopEngine := context.WithCancel(ctx)
	defer stopEngine()
	storageCtx, stopStorage := context.WithCancel(context.Background())
	defer stopStorage()
	// Aligned windows can arrive together. Charge queued samples as well as
	// record slots so neither large windows nor compact gaps grow without bound.
	records, err := storage.NewInbox(max(1024, len(cfg.Targets)*2), cfg.Runtime.MaxBufferedSamples)
	if err != nil {
		pipeline.Close()
		return stats, err
	}
	type engineResult struct {
		stats engine.Stats
		err   error
	}
	type storageResult struct {
		stats storage.Stats
		err   error
	}
	engines := make(chan engineResult, 1)
	stores := make(chan storageResult, 1)
	go func() {
		s, e := engine.Run(engineCtx, cfg, records.TryPut, logger)
		records.Close()
		engines <- engineResult{s, e}
	}()
	go func() { s, e := pipeline.Run(storageCtx, records); stores <- storageResult{s, e} }()
	parentDone := ctx.Done()
	var timer *time.Timer
	var deadline <-chan time.Time
	startDrain := func() {
		stopEngine()
		if timer == nil {
			timer = time.NewTimer(time.Duration(cfg.Runtime.ShutdownTimeout))
			deadline = timer.C
		}
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	waiting := 2
	for waiting > 0 {
		select {
		case <-parentDone:
			parentDone = nil
			startDrain()
		case result := <-engines:
			engines = nil
			waiting--
			stats.Engine = result.stats
			retErr = errors.Join(retErr, result.err)
			startDrain()
		case result := <-stores:
			stores = nil
			waiting--
			stats.Storage = result.stats
			retErr = errors.Join(retErr, result.err)
			startDrain()
		case <-deadline:
			stopStorage()
			stats.Storage = pipeline.Stats()
			queued, samples := records.Usage()
			logger.Error("overall shutdown deadline exceeded", "storage", stats.Storage, "queued_records", queued, "queued_window_samples", samples, "unconfirmed_probe_count_known", false)
			return stats, errors.Join(retErr, errors.New("overall shutdown deadline exceeded"))
		}
	}
	// A fatal storage error can stop consumption before the engine seals its last
	// window. The producer is joined and closed, so report every remaining record.
	for {
		record, ok, _ := records.Take()
		if !ok {
			break
		}
		first, last, slots, err := record.Bounds()
		retErr = errors.Join(retErr, err)
		stats.UnconsumedRecords++
		stats.UnconsumedSlots += slots
		logger.Warn("unconsumed engine record lost", "records", 1, "planned_slots", slots, "first_planned", first, "last_planned", last)
	}
	return stats, retErr
}
