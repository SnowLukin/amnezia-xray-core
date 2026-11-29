package wireguard

import (
	"context"
	goerrors "errors"
	"io"
	stdnet "net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet"
)

// lazyOf returns the proxy of oh, an outbound on the built-in stack.
func lazyOf(oh outbound.Handler) *lazyClient {
	return oh.(proxy.GetOutbound).GetOutbound().(*lazyClient)
}

// holds reports whether the outbound holds a stack and a device.
func (c *lazyClient) holds() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.h != nil
}

// countCreates makes c count the Handlers it creates.
func countCreates(c *lazyClient) *atomic.Int32 {
	var n atomic.Int32
	create := c.create
	c.create = func() (*Handler, error) {
		n.Add(1)
		return create()
	}
	return &n
}

func TestClientCreatesStackOnFirstUse(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	base := goroutineBase(t)

	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{})
	c := lazyOf(oh)
	if c.holds() {
		t.Fatal("a new outbound holds a stack or a device")
	}
	waitGoroutines(t, base)

	roundTrip(t, oh, s)
	if !c.holds() {
		t.Fatal("the outbound holds no stack after a connection")
	}
	// The stack and the device stay for the next connection.
	roundTrip(t, oh, s)

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.holds() {
		t.Fatal("a closed outbound holds a stack or a device")
	}
	// The DNS cache of the stack ends its janitor up to a minute later.
	waitGoroutines(t, base+1)
}

func TestClientConcurrentFirstConnections(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{})
	c := lazyOf(oh)
	creates := countCreates(c)

	// Connections that find no stack must create one between them, not one
	// each.
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			if err := tcpEcho(oh, "ping "+strconv.Itoa(i)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	s.waitConns(t)
	roundTrip(t, oh, s)
	if n := creates.Load(); n != 1 {
		t.Fatalf("5 connections created %d devices, want 1", n)
	}
}

// slowDNS resolves the endpoint of an outbound to loopback after a delay, or
// fails.
type slowDNS struct {
	dns.Client
	delay   time.Duration
	err     error
	lookups atomic.Int32
}

func (d *slowDNS) LookupIP(string, dns.IPOption) ([]net.IP, uint32, error) {
	d.lookups.Add(1)
	time.Sleep(d.delay)
	if d.err != nil {
		return nil, 0, d.err
	}
	return []net.IP{{127, 0, 0, 1}}, 0, nil
}

// newResolvingClient returns a client outbound, outside any instance, that
// reaches s by the name localhost through d.
func newResolvingClient(t testing.TB, s *awgServer, priv string, addr netip.Addr, d dns.Client) *lazyClient {
	t.Helper()
	_, port, err := stdnet.SplitHostPort(s.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	conf := testClientConf(s, priv, addr, testParams)
	conf.Peers[0].Endpoint = "localhost:" + port
	c := &lazyClient{create: func() (*Handler, error) {
		tun, tnet, err := CreateNetTUN([]netip.Addr{addr}, nil, int(conf.Mtu), nil)
		if err != nil {
			return nil, err
		}
		return newHandler(conf, nil, d, &internet.MemoryStreamConfig{}, nil, nil, tun, tnet), nil
	}}
	t.Cleanup(func() { c.Close() })
	return c
}

// waitSetup waits until a connection is setting c up.
func waitSetup(t testing.TB, c *lazyClient) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		c.mu.Lock()
		running := c.initDone != nil
		c.mu.Unlock()
		if running {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no connection sets the outbound up")
		}
	}
}

type acquired struct {
	h   *Handler
	err error
}

func acquireAsync(c *lazyClient, ctx context.Context) <-chan acquired {
	ch := make(chan acquired, 1)
	go func() {
		h, err := c.acquire(ctx)
		ch <- acquired{h, err}
	}()
	return ch
}

// TestClientSetupHoldsNoLock sets the outbound up with an endpoint that takes
// a second to resolve. Meanwhile, a connection that gives up must not wait
// for it, and the others share it.
func TestClientSetupHoldsNoLock(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	base := goroutineBase(t)
	d := &slowDNS{delay: time.Second}
	c := newResolvingClient(t, s, priv, addr, d)
	creates := countCreates(c)

	first := acquireAsync(c, context.Background())
	waitSetup(t, c)
	start := time.Now()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.acquire(canceled); !goerrors.Is(err, context.Canceled) {
		t.Fatalf("a canceled connection waiting for the setup got %v", err)
	}
	if waited := time.Since(start); waited > 500*time.Millisecond {
		t.Fatalf("waited %v for the setup in flight", waited)
	}
	second := acquireAsync(c, context.Background())

	r1, r2 := <-first, <-second
	if r1.err != nil || r2.err != nil {
		t.Fatal(r1.err, r2.err)
	}
	// IpcSet resolves the endpoint, and the bind once more as it opens.
	if r1.h != r2.h || creates.Load() != 1 || d.lookups.Load() > 2 {
		t.Fatalf("2 connections created %d devices with %d lookups, want 1 with at most 2", creates.Load(), d.lookups.Load())
	}
	ctx, cancelDial := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelDial()
	conn, err := r1.h.tnet.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(testServerAddr, 7))
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	got := make([]byte, 4)
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != "ping" {
		t.Fatalf("echo: got %q, %v", got, err)
	}
	conn.Close()
	s.waitConns(t)
	c.Close()
	waitGoroutines(t, base)
}

func TestClientCloseDuringSetup(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	base := goroutineBase(t)
	c := newResolvingClient(t, s, priv, addr, &slowDNS{delay: time.Second})

	first := acquireAsync(c, context.Background())
	waitSetup(t, c)
	start := time.Now()
	c.Close()
	if waited := time.Since(start); waited > 500*time.Millisecond {
		t.Fatalf("Close waited %v for the setup in flight", waited)
	}
	if r := <-first; r.err == nil {
		t.Fatal("a connection got the device of a closed outbound")
	}
	if c.holds() {
		t.Fatal("a closed outbound kept the device created meanwhile")
	}
	waitGoroutines(t, base)
}

// TestClientFailedSetupIsShared checks that the connections waiting for a
// failing setup share its error, and that the next ones get it for a while
// instead of trying again at once.
func TestClientFailedSetupIsShared(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	base := goroutineBase(t)
	d := &slowDNS{delay: 300 * time.Millisecond, err: goerrors.New("no such host")}
	c := newResolvingClient(t, s, priv, addr, d)
	creates := countCreates(c)

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if _, err := c.acquire(context.Background()); err == nil {
				t.Error("a connection got the device of a failed setup")
			}
		})
	}
	wg.Wait()
	if n := d.lookups.Load(); n != 1 {
		t.Fatalf("3 connections looked the endpoint up %d times, want 1", n)
	}
	if _, err := c.acquire(context.Background()); err == nil || d.lookups.Load() != 1 {
		t.Fatal("a connection right after a failed setup tried again")
	}
	time.Sleep(initRetryDelay)
	if _, err := c.acquire(context.Background()); err == nil || d.lookups.Load() != 2 {
		t.Fatal("a connection after initRetryDelay did not try again")
	}
	// As upstream keeps the device of a failed setup, the next one reuses it.
	if n := creates.Load(); n != 1 {
		t.Fatalf("2 failed setups created %d devices, want 1", n)
	}
	c.Close()
	waitGoroutines(t, base)
}

func TestClientRefusesConnectionsAfterClose(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	base := goroutineBase(t)

	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{})
	c := lazyOf(oh)
	c.Close()
	conn := dial(oh, net.TCPDestination(net.IPAddress(testServerAddr.AsSlice()), 7))
	if err := conn.wait(); err != nil {
		t.Fatal("a closed outbound accepted a connection")
	}
	if c.holds() {
		t.Fatal("a closed outbound created a stack")
	}
	waitGoroutines(t, base)
}

// sourceDialer records the source address of each system dial.
type sourceDialer struct {
	internet.SystemDialer
	mu      sync.Mutex
	sources []net.Address
}

func (d *sourceDialer) Dial(ctx context.Context, src net.Address, dest net.Destination, sockopt *internet.SocketConfig) (net.Conn, error) {
	d.mu.Lock()
	d.sources = append(d.sources, src)
	d.mu.Unlock()
	return d.SystemDialer.Dial(ctx, src, dest, sockopt)
}

// TestClientSendThrough checks that the socket of the tunnel, which the first
// connection opens, leaves from the sendThrough address of the outbound.
func TestClientSendThrough(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	d := &sourceDialer{SystemDialer: &internet.DefaultSystemDialer{}}
	internet.UseAlternativeSystemDialer(d)
	t.Cleanup(func() { internet.UseAlternativeSystemDialer(nil) })

	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{Via: net.NewIPOrDomain(net.LocalHostIP)})
	roundTrip(t, oh, s)
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.sources) == 0 {
		t.Fatal("the outbound made no system dial")
	}
	for i, src := range d.sources {
		if src == nil || src.String() != net.LocalHostIP.String() {
			t.Fatalf("dial %d left from %v, want %v", i, src, net.LocalHostIP)
		}
	}
}
