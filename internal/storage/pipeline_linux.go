package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
	"netprobe/internal/spool"
	native "netprobe/internal/storage/clickhouse"
)

type lossKey struct {
	reason    string
	uncertain bool
}

type Stats struct {
	EncodedRecords, EncodedSlots                                                  uint64
	PersistedBatches, DeliveredBatches, DeliveredRecords, DeliveredSlots, Retries uint64
	DroppedRecords, DroppedSlots, UnconfirmedRecords, UnconfirmedSlots            uint64
	RetainedBatches                                                               int
	RetainedBytes                                                                 int64
	WriteLatencyMax                                                               time.Duration
}
type Pipeline struct {
	cfg    config.Settings
	logger *slog.Logger
	queue  *spool.Queue
	writer *native.Writer
	write  func(context.Context, string, []model.Record) error
	mu     sync.Mutex
	stats  Stats
	losses map[lossKey]spool.Batch
	closed bool
}

func New(cfg config.Settings, logger *slog.Logger) (*Pipeline, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.Writer.BatchSize < 1 || cfg.Writer.BatchSize > 10000 || cfg.Writer.BufferBatches < 1 ||
		cfg.Writer.BufferBatches > 1024 || time.Duration(cfg.Writer.FlushInterval) <= 0 ||
		cfg.Spool.SegmentSize < 64<<10 || cfg.Spool.SegmentSize > 64<<20 ||
		uint64(cfg.Writer.BufferBatches)*uint64(cfg.Spool.SegmentSize) > 256<<20 {
		return nil, errors.New("invalid pipeline resource limits")
	}
	logger = logger.With("node", cfg.Node.ID)
	p := &Pipeline{cfg: cfg, logger: logger, losses: make(map[lossKey]spool.Batch)}
	writer, err := native.New(cfg.ClickHouse, cfg.Writer)
	if err != nil {
		return nil, err
	}
	p.writer = writer
	p.write = writer.Write
	if cfg.Spool.Enabled {
		var recovered spool.Recovery
		p.queue, recovered, err = spool.Open(spool.Options{Directory: cfg.Spool.Directory, MaxBytes: int64(cfg.Spool.MaxSize), SegmentBytes: int64(cfg.Spool.SegmentSize), OverflowPolicy: cfg.Spool.OverflowPolicy})
		if err != nil {
			writer.Close()
			return nil, err
		}
		if err = p.queue.CheckPayloads(func(b spool.Batch) error { _, err := decodeBatch(b); return err }); err != nil {
			p.queue.Close()
			writer.Close()
			return nil, errors.New("stored batch validation failed; recovery required")
		}
		p.refreshUsage()
		if recovered.DiscardedTemporaryBytes > 0 {
			logger.Warn("unacknowledged temporary spool bytes discarded", "bytes", recovered.DiscardedTemporaryBytes, "observation_count_known", false)
		}
	} else {
		logger.Warn("disk spool disabled; buffered data is volatile", "buffer_batches", cfg.Writer.BufferBatches)
	}
	return p, nil
}
func (p *Pipeline) refreshUsage() {
	if p.queue == nil {
		return
	}
	size, count := p.queue.Usage()
	p.mu.Lock()
	p.stats.RetainedBytes = size
	p.stats.RetainedBatches = count
	p.mu.Unlock()
}
func (p *Pipeline) Stats() Stats { p.mu.Lock(); defer p.mu.Unlock(); return p.stats }
func (p *Pipeline) Close() error {
	// Caller closes only before Run or after it returns; Run joins all workers.
	if p.closed {
		return nil
	}
	p.closed = true
	err := p.writer.Close()
	if p.queue != nil {
		err = errors.Join(err, p.queue.Close())
	}
	return err
}

// All loss paths report an enclosing planned range and distinguish definite
// eviction from uncertain I/O. Stats saturate rather than wrap on huge gap sums.
func sum(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}
func (p *Pipeline) loss(b spool.Batch, reason string, uncertain bool) {
	p.mu.Lock()
	if uncertain {
		p.stats.UnconfirmedRecords = sum(p.stats.UnconfirmedRecords, b.Records)
		p.stats.UnconfirmedSlots = sum(p.stats.UnconfirmedSlots, b.Slots)
	} else {
		p.stats.DroppedRecords = sum(p.stats.DroppedRecords, b.Records)
		p.stats.DroppedSlots = sum(p.stats.DroppedSlots, b.Slots)
	}

	key := lossKey{reason, uncertain}
	pending := p.losses[key]
	if pending.Records == 0 {
		pending.First = b.First
		pending.Last = b.Last
	}
	pending.Records = sum(pending.Records, b.Records)
	pending.Slots = sum(pending.Slots, b.Slots)
	if b.First.Before(pending.First) {
		pending.First = b.First
	}
	if b.Last.After(pending.Last) {
		pending.Last = b.Last
	}
	p.losses[key] = pending
	p.mu.Unlock()
}
func (p *Pipeline) reportLoss() {
	p.mu.Lock()
	if len(p.losses) == 0 {
		p.mu.Unlock()
		return
	}
	pending := p.losses
	p.losses = make(map[lossKey]spool.Batch)
	p.mu.Unlock()
	for key, b := range pending {
		p.logger.Warn("storage records not retained", "reason", key.reason, "uncertain", key.uncertain, "records", b.Records, "planned_slots", b.Slots, "first_planned", b.First, "last_planned", b.Last)
	}
}

func (p *Pipeline) lostFrames(frames []frame, reason string) {
	if len(frames) == 0 {
		return
	}
	b := spool.Batch{First: frames[0].first, Last: frames[0].last}
	for _, f := range frames {
		b.Records++
		b.Slots = sum(b.Slots, f.slots)
		if f.first.Before(b.First) {
			b.First = f.first
		}
		if f.last.After(b.Last) {
			b.Last = f.last
		}
	}
	p.loss(b, reason, false)
}

func (p *Pipeline) assemble(ctx context.Context, input *Inbox, output chan<- encodedBatch) error {
	defer close(output)
	limit := int(p.cfg.Spool.SegmentSize) - spool.HeaderSize
	var pending encodedBatch
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var tick <-chan time.Time
	flush := func() error {
		if pending.records == 0 {
			return nil
		}
		select {
		case output <- pending:
			pending = encodedBatch{}
			timer.Stop()
			tick = nil
			return nil
		case <-ctx.Done():
			p.loss(pending.disk(), "batch_buffer_shutdown", false)
			pending = encodedBatch{}
			return ctx.Err()
		}
	}
	for {
		select {
		case <-ctx.Done():
			if pending.records > 0 {
				p.loss(pending.disk(), "partial_batch_shutdown", false)
			}
			return ctx.Err()
		case <-tick:
			if err := flush(); err != nil {
				return err
			}
		case <-input.Ready():
			record, ok, closed := input.Take()
			if !ok {
				if closed {
					return flush()
				}
				continue
			}
			var frames []frame
			bytes := 0
			err := encodeFrames(record, limit, func(f frame) error {
				bytes += len(f.data) + frameHeader
				if bytes > 64<<20 {
					return errors.New("encoded window exceeds memory limit")
				}
				frames = append(frames, f)
				return nil
			})
			if err != nil {
				first, last, slots, boundsErr := record.Bounds()
				if boundsErr == nil {
					p.loss(spool.Batch{Records: 1, Slots: slots, First: first, Last: last}, "invalid_record", false)
				}
				if pending.records > 0 {
					p.loss(pending.disk(), "encoding_failure", false)
				}
				return errors.New("cannot encode probe record for durable storage")
			}
			for i, f := range frames {
				if !pending.fits(f, p.cfg.Writer.BatchSize, limit) {
					if err := flush(); err != nil {
						p.lostFrames(frames[i:], "fragment_shutdown")
						return err
					}
				}
				if pending.records == 0 {
					timer.Reset(time.Duration(p.cfg.Writer.FlushInterval))
					tick = timer.C
				}
				pending.add(f)
				p.mu.Lock()
				p.stats.EncodedRecords++
				p.stats.EncodedSlots = sum(p.stats.EncodedSlots, f.slots)
				p.mu.Unlock()
				if pending.records >= p.cfg.Writer.BatchSize {
					if err := flush(); err != nil {
						p.lostFrames(frames[i+1:], "fragment_shutdown")
						return err
					}
				}
			}
		}
	}
}

func (p *Pipeline) persist(ctx context.Context, input <-chan encodedBatch, wake chan<- struct{}) error {
	// On cancellation, assembler stops and closes input. Drain all already encoded
	// volatile batches to make their loss visible without inventing durable state.
	discard := func(reason string) {
		for b := range input {
			p.loss(b.disk(), reason, false)
		}
	}
	for {
		select {
		case <-ctx.Done():
			discard("persistence_shutdown")
			return ctx.Err()
		case b, ok := <-input:
			if !ok {
				return nil
			}
			_, lost, err := p.queue.Append(b.disk())
			p.refreshUsage()
			if lost.Batches > 0 {
				p.loss(spool.Batch{Records: lost.Records, Slots: lost.Slots, First: lost.First, Last: lost.Last}, "spool_"+p.cfg.Spool.OverflowPolicy, false)
			}
			if err != nil {
				if errors.Is(err, spool.ErrFull) {
					continue
				}
				p.loss(b.disk(), "spool_io_failure", true)
				// Run cancels assembler when this worker returns; draining happens in Run.
				return errors.New("disk queue append failed; recovery required")
			}
			p.mu.Lock()
			p.stats.PersistedBatches++
			p.mu.Unlock()
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}
func backoff(attempt int) time.Duration {
	base := 250 * time.Millisecond * time.Duration(1<<min(attempt, 6))
	return base/2 + time.Duration(mathrand.Int64N(int64(base/2)+1))
}
func (p *Pipeline) send(ctx context.Context, b spool.Batch, records []model.Record) error {
	start := time.Now()
	err := p.write(ctx, b.ID, records)
	p.mu.Lock()
	p.stats.WriteLatencyMax = max(p.stats.WriteLatencyMax, time.Since(start))
	p.mu.Unlock()
	if err == nil {
		p.mu.Lock()
		p.stats.DeliveredBatches++
		p.stats.DeliveredRecords = sum(p.stats.DeliveredRecords, b.Records)
		p.stats.DeliveredSlots = sum(p.stats.DeliveredSlots, b.Slots)
		p.mu.Unlock()
		p.logger.Debug("database batch acknowledged", "records", b.Records, "planned_slots", b.Slots, "latency", time.Since(start))
	}
	return err
}

func (p *Pipeline) deliverDisk(ctx context.Context, wake <-chan struct{}, persistDone <-chan struct{}) error {
	attempts := 0
	lastWarning := time.Time{}
	finished := false
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Once persistence has finished, make one final attempt on each retained
		// batch. A failure from before input closure must not suppress that attempt
		// merely because shutdown interrupts its retry backoff.
		select {
		case <-persistDone:
			finished = true
		default:
		}
		b, err := p.queue.Peek()
		if errors.Is(err, spool.ErrEmpty) {
			if finished {
				return nil
			}
			select {
			case <-persistDone:
				finished = true
				continue
			case <-wake:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err != nil {
			return errors.New("disk queue read failed; retained data requires recovery")
		}
		// Decode errors are permanent and must not silently block the oldest batch
		// forever while new data evicts it. Validate separately from retryable INSERT.
		records, err := decodeBatch(b)
		if err != nil {
			return errors.New("stored batch is invalid; retained data requires recovery")
		}
		err = p.send(ctx, b, records)
		if err == nil {
			if err = p.queue.Ack(b.ID); err != nil && !errors.Is(err, spool.ErrNotFound) {
				return errors.New("disk queue acknowledgement uncertain; recovery required")
			}
			p.refreshUsage()
			attempts = 0
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.mu.Lock()
		p.stats.Retries++
		p.mu.Unlock()
		if time.Since(lastWarning) >= time.Second {
			p.logger.Warn("database write failed; batch retained", "error", err, "batch_id", b.ID)
			lastWarning = time.Now()
		}
		if finished {
			return nil // Final attempt failed; preserve durable backlog for restart.
		}
		wait := time.NewTimer(backoff(attempts))
		attempts++
		select {
		case <-wait.C:
		case <-persistDone:
			wait.Stop()
			finished = true
		case <-ctx.Done():
			wait.Stop()
			return ctx.Err()
		}
	}
}

func (p *Pipeline) deliverMemory(ctx context.Context, input <-chan encodedBatch) error {
	lastWarning := time.Time{}
	for b := range input {
		if ctx.Err() != nil {
			p.loss(b.disk(), "volatile_shutdown", false)
			continue
		}
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return err
		}
		disk := b.disk()
		disk.ID = hex.EncodeToString(id[:])
		records, err := decodeBatch(disk)
		if err != nil {
			p.loss(disk, "invalid_volatile_batch", false)
			return err
		}
		attempts := 0
		for {
			err := p.send(ctx, disk, records)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				p.loss(disk, "volatile_shutdown", true)
				break
			}
			p.mu.Lock()
			p.stats.Retries++
			p.mu.Unlock()
			if time.Since(lastWarning) >= time.Second {
				p.logger.Warn("database write failed; batch retained in memory", "error", err, "batch_id", disk.ID)
				lastWarning = time.Now()
			}
			timer := time.NewTimer(backoff(attempts))
			attempts++
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
		}
	}
	return ctx.Err()
}

// Run consumes until input closes. Cancellation is a hard storage-drain deadline;
// it is not the initial request to stop probing. With durable spooling, a failed
// final INSERT leaves files for restart and does not prevent orderly shutdown.
func (p *Pipeline) Run(ctx context.Context, input *Inbox) (stats Stats, retErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	batches := make(chan encodedBatch, p.cfg.Writer.BufferBatches)
	type result struct {
		worker string
		err    error
	}
	done := make(chan result, 3)
	go func() { done <- result{"assemble", p.assemble(ctx, input, batches)} }()
	workers := 2
	if p.queue != nil {
		workers = 3
		wake := make(chan struct{}, 1)
		persistDone := make(chan struct{})
		go func() { err := p.persist(ctx, batches, wake); close(persistDone); done <- result{"persist", err} }()
		go func() { done <- result{"deliver", p.deliverDisk(ctx, wake, persistDone)} }()
	} else {
		go func() { done <- result{"deliver", p.deliverMemory(ctx, batches)} }()
	}
	ticker := time.NewTicker(time.Second)
	lastStatus := time.Now()
	defer ticker.Stop()
	p.logger.Info("storage pipeline started", "durable", p.queue != nil, "buffer_batches", cap(batches), "batch_bytes", int(p.cfg.Spool.SegmentSize)-spool.HeaderSize)
	for workers > 0 {
		select {
		case result := <-done:
			workers--
			if result.err != nil {
				retErr = errors.Join(retErr, result.err)
				cancel()
			}
		case <-ticker.C:
			p.reportLoss()
			if time.Since(lastStatus) >= 30*time.Second {
				p.logger.Info("storage pipeline status", "stats", p.Stats())
				lastStatus = time.Now()
			}
		}
	}
	// A permanent persistence failure can leave encoded batches queued. All
	// producers are now joined, so drain without racing a late send.
	for b := range batches {
		p.loss(b.disk(), "pipeline_failure", false)
	}
	if p.queue != nil {
		size, count := p.queue.Usage()
		p.mu.Lock()
		p.stats.RetainedBytes = size
		p.stats.RetainedBatches = count
		p.mu.Unlock()
	}
	p.reportLoss()
	retErr = errors.Join(retErr, p.Close())
	stats = p.Stats()
	p.logger.Info("storage pipeline stopped", "stats", stats, "clean", retErr == nil)
	return stats, retErr
}
