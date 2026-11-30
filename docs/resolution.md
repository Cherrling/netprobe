# DNS refresh

`internal/resolver.Cache` is implemented and wired into the [runtime engine](runtime.md).
It accepts target hosts, a refresh interval, lookup timeout and a worker limit.
The public constructor uses Go's context-aware resolver with `PreferGo` and
`StrictErrors`, avoiding dependency on uncancellable libc resolver threads.

IP literals are available immediately and never expire. IPv4-mapped literals are
normalized. Duplicate DNS names share an entry and a lookup; matching is
case-insensitive, but a trailing dot is preserved because it changes resolver
search-list semantics. Initial selection prefers IPv4 and then the lowest address.
Once selected, an IP is retained while it remains in subsequent answers, regardless
of answer ordering. Removing that IP selects a new address. Invalid, unspecified,
multicast and scoped addresses are excluded.

The coordinator maintains a heap of refresh deadlines and fixed worker/queue
limits. A hostname has at most one outstanding lookup. No DNS operation runs in
the probe scheduler, and `Address(target, now)` only reads a locked snapshot.
Unresolved or invalidated names return false; the dispatcher must record an
unsent DNS_ERROR rather than loss. The backend request pins the IP returned at
dispatch, so a later DNS change cannot relabel an in-flight probe.

A successful answer is valid for at most `refresh + lookup timeout` from lookup
completion. The extra timeout allows a bounded refresh grace. Failure or an
answer with no usable addresses immediately clears the prior address. A queued
or blocked refresh cannot extend validity indefinitely. Lookup completion starts
the next refresh interval; failures retry at that interval, without a tight loop.
This is application-level periodic resolution, not an authoritative DNS TTL cache.

Updates are coalesced notifications; callers reread snapshots. Stats report unique
DNS host entries, outstanding lookups (queued and running), success and failure
counts. Closing cancels queued/running resolution, joins workers and closes update
notifications. Literal-only configurations create no DNS workers.

Tests cover deduplication, literal addresses, expiry, failure invalidation,
address changes, stable selection, worker limits and cancellation. A real local
UDP DNS server additionally verifies Go DNS queries through a successful A answer,
SERVFAIL and a changed A answer. Test DNS traffic stays on loopback; system resolver
configuration is not modified. Formatting, vet, tests and race checks passed from
the local `/tmp/netprobe-work` validation copy.
