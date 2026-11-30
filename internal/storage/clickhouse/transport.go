package clickhouse

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"syscall"
	"time"
)

// The driver's initial Native handshake uses its own timeout and can return
// without closing the socket. Track connections and close them on operation
// cancellation/failure, covering both that handshake and ordinary queries.
type connections struct {
	mu   sync.Mutex
	live *trackedConn
}
type trackedConn struct {
	net.Conn
	owner *connections
}

// Preserve the driver's socket-health check when wrapping TCP or TLS. Without
// this forwarding, a locally cancelled pooled socket appears healthy on reuse.
func (c *trackedConn) SyscallConn() (syscall.RawConn, error) {
	raw := c.Conn
	if secure, ok := raw.(*tls.Conn); ok {
		raw = secure.NetConn()
	}
	socket, ok := raw.(syscall.Conn)
	if !ok {
		return nil, errors.New("native socket has no raw connection")
	}
	return socket.SyscallConn()
}

func (c *trackedConn) Close() error {
	c.owner.mu.Lock()
	if c.owner.live == c {
		c.owner.live = nil
	}
	c.owner.mu.Unlock()
	return c.Conn.Close()
}
func (c *connections) dial(ctx context.Context, address string, timeout time.Duration, secure *tls.Config) (net.Conn, error) {
	// Operations are serialized and the driver has a one-connection pool.
	// A new dial means any previously tracked socket is a failed earlier endpoint
	// or stale pool entry. Close it before trying another address.
	if err := c.closeAll(); err != nil {
		return nil, err
	}
	d := &net.Dialer{Timeout: timeout}
	var raw net.Conn
	var err error
	if secure == nil {
		raw, err = d.DialContext(ctx, "tcp", address)
	} else {
		raw, err = (&tls.Dialer{NetDialer: d, Config: secure}).DialContext(ctx, "tcp", address)
	}
	if err != nil {
		return nil, err
	}
	tracked := &trackedConn{Conn: raw, owner: c}
	c.mu.Lock()
	c.live = tracked
	c.mu.Unlock()
	if err = ctx.Err(); err != nil {
		tracked.Close()
		return nil, err
	}
	return tracked, nil
}
func (c *connections) closeAll() error {
	c.mu.Lock()
	conn := c.live
	c.mu.Unlock()
	if conn == nil {
		return nil
	}
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// Serialize operations so a cancellation can never close another caller's
// socket. Queue acquisition consumes the same timeout as validation and INSERT.
func (w *Writer) begin(ctx context.Context) (context.Context, func(error), error) {
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	if err := ctx.Err(); err != nil {
		cancel()
		return nil, nil, err
	}
	select {
	case w.gate <- struct{}{}:
	case <-ctx.Done():
		cancel()
		return nil, nil, ctx.Err()
	}
	if w.closed {
		<-w.gate
		cancel()
		return nil, nil, errors.New("ClickHouse writer closed")
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); _ = w.sockets.closeAll() })
	finish := func(err error) {
		if !stop() {
			<-done
		}
		if err != nil {
			_ = w.sockets.closeAll()
		}
		cancel()
		<-w.gate
	}
	return ctx, finish, nil
}
