// Package engine connects scheduling, resolution, transport and window collection.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"time"

	"netprobe/internal/collector"
	"netprobe/internal/config"
	"netprobe/internal/model"
	"netprobe/internal/probe"
	"netprobe/internal/probe/icmp"
	"netprobe/internal/probe/tcp"
	"netprobe/internal/resolver"
	"netprobe/internal/scheduler"
)

// Both transports implement the same bounded submission/completion lifecycle.
type backend interface {
	TrySubmit(probe.Request) error
	Receive(context.Context) (model.Result, error)
	Close() error
}
type completion struct {
	result   model.Result
	protocol string
	closed   bool
	err      error
}
type Stats struct {
	Counts                          model.Counts
	Submitted                       uint64
	Records                         uint64
	DroppedRecords, DroppedSlots    uint64
	MaxInflight, MaxBufferedSamples int
	MaxScheduleDelay                time.Duration
}
type loss struct {
	records, slots uint64
	first, last    time.Time
}

// Run requires a validated configuration and a buffered output channel owned by
// the caller. It never waits for output consumption. Overflow drops newest records
// with loss counts and time ranges in structured logs. The caller closes output
// after Run returns, and is responsible for durable buffering and acknowledgement.
func Run(ctx context.Context, cfg *config.Config, output chan<- model.Record, logger *slog.Logger) (stats Stats, retErr error) {
	if ctx == nil || cfg == nil || output == nil || cap(output) == 0 {
		return stats, errors.New("engine requires context, configuration and buffered output")
	}
	if cfg.Runtime.MaxInflight < 1 || cfg.Runtime.MaxInflight > 65535 || cfg.Runtime.MaxBufferedSamples < cfg.Runtime.MaxInflight || cfg.Runtime.MaxBufferedSamples > 1000000 || time.Duration(cfg.Runtime.ShutdownTimeout) <= 0 {
		return stats, errors.New("invalid engine resource limits")
	}
	if logger == nil {
		logger = slog.Default()
	}
	targets := append([]config.Target{}, cfg.Targets...)
	collect, err := collector.New(cfg.Node, targets, cfg.Runtime.MaxBufferedSamples)
	if err != nil {
		return stats, err
	}
	backends := make(map[string]backend)
	hosts := make([]string, len(targets))
	var needTCP, needICMP, v4, v6 bool
	for i, t := range targets {
		hosts[i] = t.Host
		switch t.Protocol {
		case "tcp":
			needTCP = true
		case "icmp":
			needICMP = true
			ip, err := netip.ParseAddr(t.Host)
			if err != nil {
				v4 = true
				v6 = true
			} else if ip.Unmap().Is4() {
				v4 = true
			} else {
				v6 = true
			}
		default:
			return stats, errors.New("unsupported probe protocol")
		}
	}
	// Before the receiver goroutines start, backend Close retains accepted results
	// in its own buffer; startup failure therefore cannot leak a running backend.
	cleanupStartup := func() {
		for _, b := range backends {
			retErr = errors.Join(retErr, b.Close())
		}
	}
	if needTCP {
		b, err := tcp.New(cfg.Runtime.TCPMaxInflight)
		if err != nil {
			return stats, fmt.Errorf("open TCP backend: %w", err)
		}
		backends["tcp"] = b
	}
	if needICMP {
		b, err := icmp.New(icmp.Options{Capacity: cfg.Runtime.MaxInflight, Mode: cfg.Runtime.ICMPMode, IPv4: v4, IPv6: v6})
		if err != nil {
			retErr = fmt.Errorf("open ICMP backend: %w", err)
			cleanupStartup()
			return stats, retErr
		}
		backends["icmp"] = b
	}
	dns, err := resolver.New(hosts, time.Duration(cfg.Runtime.DNSRefresh), time.Duration(cfg.Runtime.DNSLookupTimeout), cfg.Runtime.DNSWorkers)
	if err != nil {
		retErr = err
		cleanupStartup()
		return stats, retErr
	}
	start := time.Now()
	plan, err := scheduler.New(targets, start)
	if err != nil {
		retErr = err
		dns.Close()
		cleanupStartup()
		return stats, retErr
	}
	receiveCtx, stopReceivers := context.WithCancel(context.Background())
	defer stopReceivers()
	results := make(chan completion, cfg.Runtime.MaxInflight+len(backends))
	receiverDone := make(chan struct{}, len(backends))
	for protocol, b := range backends {
		go func(protocol string, b backend) {
			defer func() { receiverDone <- struct{}{} }()
			for {
				r, err := b.Receive(receiveCtx)
				event := completion{result: r, protocol: protocol}
				if err != nil {
					if receiveCtx.Err() != nil {
						return
					}
					event.closed = true
					event.err = b.Close()
					if !errors.Is(err, probe.ErrClosed) {
						event.err = errors.Join(err, event.err)
					}
				}
				select {
				case results <- event:
				case <-receiveCtx.Done():
					return
				}
				if event.closed {
					return
				}
			}
		}(protocol, b)
	}
	inflight := 0
	dropped := loss{}
	reportLoss := func() {
		if dropped.records > 0 {
			logger.Warn("probe records dropped", "node", cfg.Node.ID, "records", dropped.records, "planned_slots", dropped.slots, "first_planned", dropped.first, "last_planned", dropped.last, "reason", "output_queue_full")
			dropped = loss{}
		}
	}
	emit := func(record model.Record) error {
		select {
		case output <- record:
			stats.Records++
		default:
			first, last, slots, err := record.Bounds()
			if err != nil {
				return err
			}
			stats.DroppedRecords++
			stats.DroppedSlots += slots
			dropped.records++
			dropped.slots += slots
			if dropped.first.IsZero() || first.Before(dropped.first) {
				dropped.first = first
			}
			if last.After(dropped.last) {
				dropped.last = last
			}
		}
		return nil
	}
	drain := func() error {
		for {
			w, ok := collect.Take()
			if !ok {
				return nil
			}
			if err := emit(model.Record{Window: &w}); err != nil {
				return err
			}
		}
	}
	completed := func(r model.Result) error {
		if err := collect.Complete(r); err != nil {
			return err
		}
		stats.Counts.Add(r)
		if r.ScheduleDelay > stats.MaxScheduleDelay {
			stats.MaxScheduleDelay = r.ScheduleDelay
		}
		return drain()
	}
	missing := func(task model.Task, count uint64) error {
		gap, err := collect.Missing(task, count)
		if err != nil {
			return err
		}
		stats.Counts.Planned += count
		stats.Counts.NotSent += count
		return emit(model.Record{Gap: &gap})
	}
	handle := func(e scheduler.Event) {
		if retErr != nil || ctx.Err() != nil {
			return
		}
		switch e.Kind {
		case scheduler.Missed:
			retErr = missing(e.Task, e.Count)
		case scheduler.ClockReset:
			change, err := collect.NewEpoch(e.Epoch, e.PreviousWall, e.Wall)
			if err != nil {
				retErr = err
				return
			}
			retErr = errors.Join(emit(model.Record{Clock: &change}), drain())
		case scheduler.Dispatch:
			stats.MaxScheduleDelay = max(stats.MaxScheduleDelay, e.Delay)
			if inflight >= cfg.Runtime.MaxInflight {
				retErr = missing(e.Task, 1)
				return
			}
			ip, resolved := dns.Address(e.Task.Target, time.Now())
			if err := collect.Reserve(e.Task, ip); err != nil {
				if errors.Is(err, collector.ErrFull) {
					retErr = missing(e.Task, 1)
				} else {
					retErr = err
				}
				return
			}
			stats.MaxBufferedSamples = max(stats.MaxBufferedSamples, collect.BufferedSamples())
			if !resolved {
				retErr = completed(model.Result{Task: e.Task, Status: model.DNSError, ScheduleDelay: e.Delay})
				return
			}
			target := targets[e.Task.Target]
			request := probe.Request{Task: e.Task, IP: ip, Port: target.Port, Timeout: target.Timeout, ScheduleDelay: e.Delay}
			if target.Protocol == "icmp" {
				request.PayloadSize = target.PayloadSize
			}
			if err := backends[target.Protocol].TrySubmit(request); err != nil {
				status := model.LocalError
				if errors.Is(err, probe.ErrFull) {
					status = model.NotSent
				}
				retErr = completed(model.Result{Task: e.Task, IP: ip, Status: status, ScheduleDelay: e.Delay})
				return
			}
			inflight++
			stats.Submitted++
			stats.MaxInflight = max(stats.MaxInflight, inflight)
		}
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	lastLossReport, lastStatus := start, start
	logger.Info("probe engine started", "node", cfg.Node.ID, "targets", len(targets), "max_inflight", cfg.Runtime.MaxInflight)
	running := true
	for running && retErr == nil {
		select {
		case <-ctx.Done():
			running = false
		case event := <-results:
			if event.closed {
				retErr = errors.Join(fmt.Errorf("%s backend stopped unexpectedly", event.protocol), event.err)
				break
			}
			inflight--
			retErr = completed(event.result)
		case <-timer.C:
			now := time.Now()
			elapsed := now.Sub(start)
			if err := plan.Poll(now, elapsed, handle); err != nil {
				retErr = errors.Join(retErr, err)
			}
			collect.Advance(now)
			retErr = errors.Join(retErr, drain())
			wait := plan.Next() - time.Since(start)
			if wait < 0 {
				wait = 0
			}
			if wait > time.Second {
				wait = time.Second
			}
			timer.Reset(wait)
			if now.Sub(lastLossReport) >= time.Second {
				reportLoss()
				lastLossReport = now
			}
			if now.Sub(lastStatus) >= 30*time.Second {
				logger.Info("probe engine status", "node", cfg.Node.ID, "targets", len(targets), "inflight", inflight, "buffered_samples", collect.BufferedSamples(), "sent", stats.Counts.Sent, "received", stats.Counts.OK, "network_failures", stats.Counts.NetworkFailure, "probe_errors", stats.Counts.ProbeError, "schedule_delay_max", stats.MaxScheduleDelay, "dns", dns.Stats())
				lastStatus = now
			}
		}
	}
	// Stop scheduling first; then retain and drain the actual transport outcomes.
	// A single deadline covers all backend/DNS closure and result collection.
	shutdown := time.NewTimer(time.Duration(cfg.Runtime.ShutdownTimeout))
	defer shutdown.Stop()
	collect.Close()
	retErr = errors.Join(retErr, drain())
	stopped := make(chan error, 1)
	go func() {
		var err error
		for _, b := range backends {
			err = errors.Join(err, b.Close())
		}
		dns.Close()
		for range backends {
			<-receiverDone
		}
		stopped <- err
	}()
	shuttingDown := true
	for shuttingDown {
		select {
		case event := <-results:
			if event.closed {
				retErr = errors.Join(retErr, event.err)
				continue
			}
			inflight--
			retErr = errors.Join(retErr, completed(event.result))
		case err := <-stopped:
			retErr = errors.Join(retErr, err)
			// Receiver completion means every remaining result is now in this channel.
			for len(results) > 0 {
				event := <-results
				if event.closed {
					retErr = errors.Join(retErr, event.err)
				} else {
					inflight--
					retErr = errors.Join(retErr, completed(event.result))
				}
			}
			shuttingDown = false
		case <-shutdown.C:
			logger.Error("probe shutdown deadline exceeded", "node", cfg.Node.ID, "unconfirmed_inflight", inflight, "buffered_samples", collect.BufferedSamples(), "range_start", start.UTC(), "range_end", time.Now().UTC())
			retErr = errors.Join(retErr, errors.New("probe shutdown deadline exceeded"))
			shuttingDown = false
		}
	}
	reportLoss()
	if collect.Pending() != 0 || collect.BufferedSamples() != 0 {
		retErr = errors.Join(retErr, fmt.Errorf("uncollected results: pending=%d buffered=%d", collect.Pending(), collect.BufferedSamples()))
	}
	logger.Info("probe engine stopped", "node", cfg.Node.ID, "planned", stats.Counts.Planned, "sent", stats.Counts.Sent, "records", stats.Records, "dropped_records", stats.DroppedRecords, "dropped_slots", stats.DroppedSlots, "clean", retErr == nil)
	return stats, retErr
}
