package bennunats_test

import (
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	bennunats "github.com/bilus/bennu-nats"
)

// cluster is a NATS cluster with JetStream inside the test.
type cluster struct {
	dir     string
	clients []string
	routes  []string
	servers []*server.Server
}

// newCluster returns a cluster of three servers, none of which runs.
func newCluster(t *testing.T) *cluster {
	t.Helper()
	return newClusterWithSize(t, 3)
}

// newClusterWithSize returns a cluster of so many servers, none of which runs.
func newClusterWithSize(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{dir: t.TempDir(), clients: nil, routes: nil, servers: make([]*server.Server, size)}
	for range c.servers {
		c.clients, c.routes = append(c.clients, loopbackAddress()), append(c.routes, loopbackAddress())
	}
	t.Cleanup(func() {
		for i := range c.servers {
			c.stop(i)
		}
	})
	return c
}

// startCluster returns a cluster whose three servers run.
func startCluster(t *testing.T) *cluster {
	t.Helper()
	c := newCluster(t)
	for i := range c.servers {
		c.start(t, i)
	}
	return c
}

// start runs the server i, with the files of its earlier run.
func (c *cluster) start(t *testing.T, i int) {
	t.Helper()
	name := "server" + strconv.Itoa(i)
	host, port := splitAddress(t, c.clients[i])
	routeHost, routePort := splitAddress(t, c.routes[i])
	var peers []*url.URL
	for _, address := range c.routes {
		peers = append(peers, &url.URL{Scheme: "nats", Host: address})
	}
	srv, err := server.NewServer(&server.Options{
		ServerName: name, Host: host, Port: port, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: filepath.Join(c.dir, name),
		Cluster: server.ClusterOpts{Name: "test", Host: routeHost, Port: routePort}, Routes: peers,
	})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	c.servers[i] = srv
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatalf("%s did not start within 5 seconds", name)
	}
}

// stop ends the server i, unless it is stopped already.
func (c *cluster) stop(i int) {
	if c.servers[i] != nil {
		c.servers[i].Shutdown()
		c.servers[i].WaitForShutdown()
		c.servers[i] = nil
	}
}

// dial returns a bus that uses the server i alone, also after an interruption.
func (c *cluster) dial(t *testing.T, i int, opts ...nats.Option) *bennunats.Bus {
	t.Helper()
	opts = append(opts, nats.IgnoreDiscoveredServers(), nats.MaxReconnects(-1), nats.ReconnectWait(20*time.Millisecond))
	bus, err := bennunats.Dial("nats://"+c.clients[i], opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bus.Close)
	return bus
}

// newStore returns a registry store on a connection of its own to the server i.
func (c *cluster) newStore(t *testing.T, i int, opts ...bennunats.RegistryStoreOption) *bennunats.RegistryStore {
	t.Helper()
	return openStore(t, c.dial(t, i), opts...)
}

// openStore returns a registry store on the bus.
func openStore(t *testing.T, b *bennunats.Bus, opts ...bennunats.RegistryStoreOption) *bennunats.RegistryStore {
	t.Helper()
	store, err := bennunats.NewRegistryStore(t.Context(), b, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// isFree reports whether no program listens at the address.
func isFree(address string) bool {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return false
	}
	return l.Close() == nil
}

func splitAddress(t *testing.T, address string) (host string, port int) {
	t.Helper()
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	port, err = strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	return host, port
}

// assertEventually fails the test unless the condition holds within ten seconds.
func assertEventually(t *testing.T, condition func() bool, format string, args ...any) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !condition(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited 10 seconds for "+format, args...)
		}
	}
}
