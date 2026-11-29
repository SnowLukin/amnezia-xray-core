package wireguard

import (
	"net/netip"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/net"
)

// TestClientDialEndsWithTheConnection opens a UDP flow to a name the DNS inside
// the tunnel never answers for, and ends the connection: its lookup must end
// with it instead of trying every server of the tunnel twice, 10 s each.
func TestClientDialEndsWithTheConnection(t *testing.T) {
	priv, pub := testKeys(t)
	addr := netip.MustParseAddr("10.9.0.2")
	s := startAWGServer(t, testParams, testPeer{pub, addr})
	inst := newTestInstance(t)
	oh := addTestClient(t, inst, "wg", s, priv, addr, &proxyman.SenderConfig{})

	c := dial(oh, net.UDPDestination(net.DomainAddress("example.com"), 7))
	time.Sleep(300 * time.Millisecond)
	c.cancel()
	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the outbound still resolves for a connection that ended")
	}
	c.up.Close()
}
