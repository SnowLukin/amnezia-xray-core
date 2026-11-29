package wireguard

import (
	"bytes"
	"context"
	goerrors "errors"
	"fmt"
	"io"
	stdnet "net"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/amnezia-vpn/amneziawg-go/v3/device"
	"github.com/xtls/xray-core/app/proxyman"
	_ "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

// testParams are AmneziaWG parameters both ends of the tests use. S4 pads
// every transport packet, so a packet sent with the padding of an
// unconfigured device is dropped by the peer.
var testParams = &AmneziaParameters{
	Jc: "3", Jmin: "50", Jmax: "1000",
	S1: "20", S2: "78", S3: "15", S4: "12",
	H1: "39131278", H2: "832138185", H3: "1436957857", H4: "1635877746",
}

// testServerAddr is where the test server echoes, inside the tunnel.
var testServerAddr = netip.MustParseAddr("10.9.0.1")

type testPeer struct {
	pub  string
	addr netip.Addr
}

// awgServer is an AmneziaWG peer on loopback. Behind it, a stack echoes
// TCP and UDP on port 7 of testServerAddr.
type awgServer struct {
	endpoint string
	pub      string

	dev *device.Device
	wg  sync.WaitGroup

	mu     sync.Mutex
	closed bool
	conns  map[stdnet.Conn]struct{}
	done   chan struct{} // closed when conns becomes empty
	flows  map[stdnet.Conn]struct{}
}

func startAWGServer(t testing.TB, params *AmneziaParameters, peers ...testPeer) *awgServer {
	t.Helper()
	conn, err := stdnet.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	priv, pub := testKeys(t)
	s := &awgServer{endpoint: conn.LocalAddr().String(), pub: pub, conns: map[stdnet.Conn]struct{}{}, flows: map[stdnet.Conn]struct{}{}}
	tun, _, err := CreateNetTUN([]netip.Addr{testServerAddr}, nil, 1420, s)
	if err != nil {
		t.Fatal(err)
	}
	dev := device.NewDevice(tun, &bind{
		ctx:        context.Background(),
		listenFunc: func(context.Context) (net.PacketConn, error) { return conn, nil },
	}, device.NewLogger(device.LogLevelSilent, ""))
	var cfg strings.Builder
	cfg.WriteString("private_key=" + priv + "\n")
	writeAmneziaParams(&cfg, params)
	for _, p := range peers {
		cfg.WriteString("public_key=" + p.pub + "\n")
		cfg.WriteString("allowed_ip=" + netip.PrefixFrom(p.addr, p.addr.BitLen()).String() + "\n")
	}
	if err := dev.IpcSet(cfg.String()); err != nil {
		t.Fatal(err)
	}
	if err := dev.Up(); err != nil {
		t.Fatal(err)
	}
	s.dev = dev
	t.Cleanup(s.close)
	return s
}

// HandleConnection echoes what the stack hands it for port 7, TCP or UDP.
// Only the TCP connections count for waitConns: a UDP flow ends only when the
// stack forgets it.
func (s *awgServer) HandleConnection(c stdnet.Conn, dest net.Destination) {
	if dest.Port != 7 || dest.Address != net.IPAddress(testServerAddr.AsSlice()) {
		c.Close()
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.Close()
		return
	}
	tcp := dest.Network == net.Network_TCP
	if tcp {
		if len(s.conns) == 0 {
			s.done = make(chan struct{})
		}
		s.conns[c] = struct{}{}
	} else {
		s.flows[c] = struct{}{}
	}
	s.wg.Add(1)
	s.mu.Unlock()
	defer s.wg.Done()
	if !tcp {
		defer c.Close()
		b := make([]byte, 2048)
		for {
			n, err := c.Read(b)
			if err != nil {
				return
			}
			c.Write(b[:n])
		}
	}
	io.Copy(c, c)
	c.Close()
	s.mu.Lock()
	delete(s.conns, c)
	if len(s.conns) == 0 {
		close(s.done)
	}
	s.mu.Unlock()
}

func (s *awgServer) close() {
	s.mu.Lock()
	s.closed = true
	for c := range s.flows {
		c.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.dev.Close()
	s.wg.Wait()
}

// waitConns waits until the clients have closed every TCP connection, so
// nothing is in flight inside the tunnel.
func (s *awgServer) waitConns(t testing.TB) {
	t.Helper()
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("server connections did not end")
	}
}

func newTestInstance(t testing.TB) *core.Instance {
	t.Helper()
	inst, err := core.New(&core.Config{
		App: []*serial.TypedMessage{serial.ToTypedMessage(&proxyman.OutboundConfig{})},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inst.Close() })
	return inst
}

// testClientConf is the config of a client outbound on the built-in stack
// that connects to s from addr.
func testClientConf(s *awgServer, priv string, addr netip.Addr, params *AmneziaParameters) *DeviceConfig {
	return &DeviceConfig{
		IsClient:    true,
		SecretKey:   priv,
		Endpoint:    []string{addr.String()},
		Mtu:         1420,
		NoKernelTun: true,
		Peers: []*PeerConfig{{
			PublicKey:  s.pub,
			Endpoint:   s.endpoint,
			AllowedIps: []string{"0.0.0.0/0"},
		}},
		Parameters: params,
	}
}

// addTestClient adds a WireGuard outbound that connects to s from addr.
func addTestClient(t testing.TB, inst *core.Instance, tag string, s *awgServer, priv string, addr netip.Addr, sender *proxyman.SenderConfig) outbound.Handler {
	t.Helper()
	err := core.AddOutboundHandler(inst, &core.OutboundHandlerConfig{
		Tag:            tag,
		SenderSettings: serial.ToTypedMessage(sender),
		ProxySettings:  serial.ToTypedMessage(testClientConf(s, priv, addr, testParams)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return inst.GetFeature(outbound.ManagerType()).(outbound.Manager).GetHandler(tag)
}

// testConn is one connection dispatched to an outbound.
type testConn struct {
	up     *pipe.Writer
	down   *pipe.Reader
	cancel context.CancelFunc
	done   chan struct{}
}

func dial(oh outbound.Handler, dest net.Destination) *testConn {
	ctx, cancel := context.WithCancel(context.Background())
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: dest, Tag: oh.Tag()}})
	upReader, upWriter := pipe.New()
	downReader, downWriter := pipe.New()
	c := &testConn{up: upWriter, down: downReader, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		oh.Dispatch(ctx, &transport.Link{Reader: upReader, Writer: downWriter})
	}()
	return c
}

// echo sends payload and checks that it comes back within timeout.
func (c *testConn) echo(payload []byte, timeout time.Duration) error {
	if err := c.up.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(append([]byte(nil), payload...))}); err != nil {
		return err
	}
	var got []byte
	deadline := time.Now().Add(timeout)
	for len(got) < len(payload) {
		mb, err := c.down.ReadMultiBufferTimeout(time.Until(deadline))
		if err != nil {
			return fmt.Errorf("echo: got %d of %d bytes: %w", len(got), len(payload), err)
		}
		for _, b := range mb {
			got = append(got, b.Bytes()...)
		}
		buf.ReleaseMulti(mb)
	}
	if !bytes.Equal(got, payload) {
		return fmt.Errorf("echo: got %q, want %q", got, payload)
	}
	return nil
}

// close ends the connection and waits until the outbound has finished with it.
func (c *testConn) close() error {
	c.cancel()
	c.up.Close()
	return c.wait()
}

// wait waits until the outbound has finished with the connection.
func (c *testConn) wait() error {
	select {
	case <-c.done:
		return nil
	case <-time.After(15 * time.Second):
		return goerrors.New("outbound did not finish the connection")
	}
}

func tcpEcho(oh outbound.Handler, payload string) error {
	c := dial(oh, net.TCPDestination(net.IPAddress(testServerAddr.AsSlice()), 7))
	err := c.echo([]byte(payload), 15*time.Second)
	return goerrors.Join(err, c.close())
}

// roundTrip carries one TCP echo through the outbound.
func roundTrip(t testing.TB, oh outbound.Handler, s *awgServer) {
	t.Helper()
	if err := tcpEcho(oh, "ping "+oh.Tag()); err != nil {
		t.Fatal(err)
	}
	s.waitConns(t)
}

// goroutineBase returns the goroutine count a test comes back to once its
// outbounds are closed. It logs first: the first log line starts a writer
// goroutine that outlives the test. Then it waits for the count to hold
// still, since the stacks of earlier tests may still be stopping.
func goroutineBase(t testing.TB) int {
	t.Helper()
	errors.LogWarning(context.Background(), "goroutine base of ", t.Name())
	n := runtime.NumGoroutine()
	held := time.Now()
	for deadline := held.Add(10 * time.Second); time.Since(held) < 200*time.Millisecond; {
		if time.Now().After(deadline) {
			t.Fatalf("the goroutine count does not settle: %d", n)
		}
		time.Sleep(20 * time.Millisecond)
		if m := runtime.NumGoroutine(); m != n {
			n, held = m, time.Now()
		}
	}
	return n
}

// waitGoroutines waits for the goroutine count to fall to want: stacks and
// devices stop some of their goroutines after Close returns.
func waitGoroutines(t testing.TB, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= want {
			return
		}
		if time.Now().After(deadline) {
			b := make([]byte, 1<<20)
			t.Fatalf("%d goroutines, want %d\n%s", n, want, b[:runtime.Stack(b, true)])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestClientFirstDatagramArrives sends a single datagram through a new
// outbound. The device reads it with the S4 padding it had before IpcSet set
// S4, and must move it behind the right padding.
func TestClientFirstDatagramArrives(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{})

	c := dial(oh, net.UDPDestination(net.IPAddress(testServerAddr.AsSlice()), 7))
	defer c.close()
	// Nothing sends the datagram again: it either arrives or not. A second
	// covers the handshake on loopback many times over.
	if err := c.echo([]byte("ping"), 2*time.Second); err != nil {
		t.Fatal("the first datagram of a new outbound got lost: ", err)
	}
}
