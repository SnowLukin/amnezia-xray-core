package wireguard

import (
	"context"
	goerrors "errors"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
)

// A client outbound on the built-in stack creates its stack and its device with
// its first connection, so an outbound that carries no connection holds
// neither: the device alone runs a pair of workers per CPU.
//
// This lives here, apart from client.go, so that the Handler keeps following
// upstream. NewClient builds the Handler on a kernel TUN as upstream does, and
// on the stack path returns a lazyClient that builds the same Handler with the
// first connection and brings its device up. Only one connection does that at
// a time, outside any lock: configuring the device resolves the endpoint and
// opens the socket of the tunnel, which takes seconds when DNS is slow, and the
// connections waiting meanwhile must be able to give up. A failed setup fails
// the connections of the next initRetryDelay too, instead of each of them
// paying for it again in turn.

var errOutboundClosed = goerrors.New("outbound closed")

// initRetryDelay is how long connections fail with the error of the last setup
// before one tries again.
const initRetryDelay = time.Second

// lazyClient is a client outbound on the built-in stack.
type lazyClient struct {
	// create builds the Handler with its stack and its device, the device
	// down.
	create func() (*Handler, error)

	// h is the Handler once a connection created it; ready once its device
	// is configured and up. A setup that fails keeps the Handler, as
	// upstream keeps the device: the next setup configures it again.
	mu     sync.Mutex
	h      *Handler
	ready  bool
	closed bool

	// initDone is closed when the connection setting the outbound up is
	// done, and is nil while none is.
	initDone chan struct{}
	// initErr fails the connections that come shortly after a failed setup.
	initErr     error
	initErrTime time.Time
}

// Process implements proxy.Outbound.Process.
func (c *lazyClient) Process(ctx context.Context, link *transport.Link, dialer internet.Dialer) error {
	// As in Handler.Process: such a connection does not create the device.
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]
	if !ob.Target.IsValid() {
		return errors.New("target not specified")
	}
	// The setup keeps a copy of the outbound for the socket of the tunnel,
	// so the gateway must be set before it, as Handler.Process sets it
	// before up.
	dialer.SetOutboundGateway(ctx, ob)
	h, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	return h.Process(ctx, link, dialer)
}

// Close ends the connections in flight and releases the stack and the device.
// The outbound accepts no connections afterwards. It does not wait for a
// setup in flight: that one closes what it created.
func (c *lazyClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.h != nil && c.initDone == nil {
		c.h.Close()
		c.h = nil
	}
	return nil
}

// acquire returns the Handler for one connection, and sets it up when no
// connection has yet.
func (c *lazyClient) acquire(ctx context.Context) (*Handler, error) {
	c.mu.Lock()
	for !c.ready {
		if c.closed {
			c.mu.Unlock()
			return nil, errOutboundClosed
		}
		if c.initErr != nil && time.Since(c.initErrTime) < initRetryDelay {
			err := c.initErr
			c.mu.Unlock()
			return nil, err
		}
		if done := c.initDone; done != nil {
			c.mu.Unlock()
			select {
			case <-done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			c.mu.Lock()
			continue
		}

		done := make(chan struct{})
		c.initDone = done
		h := c.h
		c.mu.Unlock()
		// This connection finishes the setup even when it is canceled, for
		// those waiting.
		h, err := c.setup(setupContext(ctx), h)
		c.mu.Lock()
		c.initDone = nil
		close(done)
		if c.closed {
			// Close left what the setup created to it.
			c.h = nil
			c.mu.Unlock()
			if h != nil {
				h.Close()
			}
			return nil, errOutboundClosed
		}
		c.h = h
		if err != nil {
			c.initErr, c.initErrTime = err, time.Now()
			c.mu.Unlock()
			return nil, err
		}
		c.initErr = nil
		c.ready = true
	}
	h := c.h
	c.mu.Unlock()
	return h, nil
}

// setup creates the Handler unless an earlier setup did, and brings its device
// up. Only one connection runs it at a time, without c.mu.
func (c *lazyClient) setup(ctx context.Context, h *Handler) (*Handler, error) {
	if h == nil {
		var err error
		if h, err = c.create(); err != nil {
			return nil, err
		}
	}
	return h, h.up(ctx)
}

// setupContext is the context of a setup, which the device keeps for reopening
// the socket of the tunnel until the next connection replaces it: it neither
// ends with the connection that ran the setup nor keeps its values, only
// copies of the outbounds the socket is dialed by.
func setupContext(ctx context.Context) context.Context {
	obs := session.OutboundsFromContext(ctx)
	kept := make([]*session.Outbound, len(obs))
	for i, ob := range obs {
		o := *ob
		kept[i] = &o
	}
	return session.ContextWithOutbounds(context.Background(), kept)
}
