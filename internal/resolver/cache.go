// Package resolver maintains a bounded, periodically refreshed DNS cache.
package resolver

import (
	"container/heap"
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"
)

type snapshot struct {
	ip      netip.Addr
	until   time.Time
	literal bool
}
type entry struct {
	host string
	key  int
	next time.Time
}
type deadlines []*entry

func (h deadlines) Len() int           { return len(h) }
func (h deadlines) Less(i, j int) bool { return h[i].next.Before(h[j].next) }
func (h deadlines) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *deadlines) Push(v any)        { *h = append(*h, v.(*entry)) }
func (h *deadlines) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return e
}

type answer struct {
	entry *entry
	ips   []netip.Addr
	err   error
	at    time.Time
}

type Stats struct {
	Hosts            int
	Outstanding      int
	Success, Failure uint64
}
type Cache struct {
	mu      sync.RWMutex
	targets []int
	values  []snapshot
	stats   Stats
	updates chan struct{}
	cancel  context.CancelFunc
	done    chan struct{}
}

// New uses the Go DNS resolver to keep lookup cancellation independent of libc
// resolver threads. Multiple targets for the same hostname share one lookup.
func New(hosts []string, refresh, timeout time.Duration, workers int) (*Cache, error) {
	resolver := &net.Resolver{PreferGo: true, StrictErrors: true}
	return newCache(hosts, refresh, timeout, workers, resolver.LookupNetIP)
}
func newCache(hosts []string, refresh, timeout time.Duration, workers int, lookup func(context.Context, string, string) ([]netip.Addr, error)) (*Cache, error) {
	if len(hosts) == 0 || len(hosts) > 10000 || refresh < time.Millisecond || refresh > 24*time.Hour || timeout < time.Millisecond || timeout > time.Minute || workers < 1 || workers > 64 || lookup == nil {
		return nil, errors.New("invalid DNS cache settings")
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Cache{updates: make(chan struct{}, 1), cancel: cancel, done: make(chan struct{})}
	seen := map[string]int{}
	var pending deadlines
	for _, host := range hosts {
		if host == "" || len(host) > 254 {
			cancel()
			return nil, errors.New("invalid DNS cache host")
		}
		key := strings.ToLower(host)
		ip, err := netip.ParseAddr(host)
		if err == nil {
			if ip.Zone() != "" || ip.Unmap().IsUnspecified() || ip.IsMulticast() {
				cancel()
				return nil, errors.New("invalid literal probe address")
			}
			ip = ip.Unmap()
			key = ip.String()
		}
		index, ok := seen[key]
		if !ok {
			index = len(c.values)
			seen[key] = index
			c.values = append(c.values, snapshot{ip: ip, literal: ip.IsValid()})
			if !ip.IsValid() {
				heap.Push(&pending, &entry{host: key, key: index, next: time.Now()})
			}
		}
		c.targets = append(c.targets, index)
	}
	c.stats.Hosts = len(pending)
	workers = min(workers, len(pending))
	jobs := make(chan *entry, workers)
	answers := make(chan answer, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case e := <-jobs:
					lookupCtx, stop := context.WithTimeout(ctx, timeout)
					ips, err := lookup(lookupCtx, "ip", e.host)
					stop()
					result := answer{entry: e, ips: ips, err: err, at: time.Now()}
					select {
					case answers <- result:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}
	go func() {
		defer func() {
			cancel()
			wg.Wait()
			c.mu.Lock()
			c.stats.Outstanding = 0
			c.mu.Unlock()
			close(c.updates)
			close(c.done)
		}()
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		for {
			now := time.Now()
			for len(pending) > 0 && !pending[0].next.After(now) {
				select {
				case jobs <- pending[0]:
					heap.Pop(&pending)
					c.mu.Lock()
					c.stats.Outstanding++
					c.mu.Unlock()
				default:
					goto scheduled
				}
			}
		scheduled:
			var tick <-chan time.Time
			if len(pending) > 0 && pending[0].next.After(now) {
				timer.Reset(time.Until(pending[0].next))
				tick = timer.C
			}
			select {
			case <-ctx.Done():
				return
			case result := <-answers:
				c.mu.Lock()
				old := c.values[result.entry.key]
				ip := choose(result.ips, old.ip)
				if result.err != nil || !ip.IsValid() {
					c.values[result.entry.key] = snapshot{}
					c.stats.Failure++
				} else {
					c.values[result.entry.key] = snapshot{ip: ip, until: result.at.Add(refresh + timeout)}
					c.stats.Success++
				}
				c.stats.Outstanding--
				c.mu.Unlock()
				result.entry.next = result.at.Add(refresh)
				heap.Push(&pending, result.entry)
				select {
				case c.updates <- struct{}{}:
				default:
				}
			case <-tick:
			}
		}
	}()
	return c, nil
}

// Address never waits for DNS. Expiration bounds stale data even while a refresh
// is queued or blocked. Failed lookups immediately invalidate the previous IP.
// The dispatcher turns false into an unsent DNS_ERROR result, not packet loss.
func (c *Cache) Address(target int, now time.Time) (netip.Addr, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if target < 0 || target >= len(c.targets) {
		return netip.Addr{}, false
	}
	v := c.values[c.targets[target]]
	if !v.ip.IsValid() || (!v.literal && !now.Before(v.until)) {
		return netip.Addr{}, false
	}
	return v.ip, true
}
func (c *Cache) Stats() Stats { c.mu.RLock(); defer c.mu.RUnlock(); return c.stats }

// Updates coalesces notifications; callers reread current addresses rather than
// assuming one notification per host. It closes when the cache stops.
func (c *Cache) Updates() <-chan struct{} { return c.updates }
func (c *Cache) Close()                   { c.cancel(); <-c.done }

// Retain an address while it remains in the answer to avoid needless splits when
// DNS rotates response order. Otherwise prefer IPv4, then the lowest address.
func choose(ips []netip.Addr, current netip.Addr) netip.Addr {
	var best netip.Addr
	for _, ip := range ips {
		if !ip.IsValid() || ip.Zone() != "" {
			continue
		}
		ip = ip.Unmap()
		if ip.IsUnspecified() || ip.IsMulticast() {
			continue
		}
		if ip == current {
			return ip
		}
		if !best.IsValid() || (ip.Is4() && !best.Is4()) || (ip.Is4() == best.Is4() && ip.Compare(best) < 0) {
			best = ip
		}
	}
	return best
}
