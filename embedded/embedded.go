// Package embedded lets bennunats.Serve run a NATS server inside each process of a bennu application.
//
// Usage:
//
//	import (
//		bennunats "github.com/bilus/bennu-nats"
//		_ "github.com/bilus/bennu-nats/embedded"
//	)
//
//	transport, err := bennunats.Serve(bennunats.Cluster{Name: "app", Listen: "0.0.0.0:6222", Peers: peers})
//
// The servers of the processes join one cluster, so the application needs no
// separate NATS server. A server joins its peers in the background; until then
// a published message reaches its own process alone.
//
// For bennunats.NewRegistryStore, run three processes or more, and give each server a name and a
// directory that stay the same after a restart, as a StatefulSet of Kubernetes does:
//
//	bennunats.Cluster{
//		Name: "app", Listen: "0.0.0.0:6222", Peers: []string{"app-1.app:6222", "app-2.app:6222"},
//		Server: "app-0", StoreDir: "/data/nats",
//	}
package embedded

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	bennunats "github.com/bilus/bennu-nats"
)

func init() { bennunats.RegisterServer(serve) }

// serve starts a NATS server in this process and returns its only client bus.
// Closing the bus stops the server.
func serve(cluster bennunats.Cluster) (*bennunats.Bus, error) {
	token := rand.Text()
	opts, err := serverOptions(cluster, token)
	if err != nil {
		return nil, err
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("embedded: %w", err)
	}
	var failure startFailure
	srv.SetLogger(&failure, false, false)
	go srv.Start()
	if !srv.ReadyForConnections(startTimeout) {
		srv.Shutdown()
		return nil, fmt.Errorf("embedded: the server did not start at %s within %v%s", cluster.Listen, startTimeout, failure.suffix())
	}
	bus, err := bennunats.Dial("", nats.InProcessServer(srv), nats.Token(token), nats.ClosedHandler(func(*nats.Conn) { srv.Shutdown() }))
	if err != nil {
		srv.Shutdown()
		return nil, err //nolint:wrapcheck // Dial names the package and the step
	}
	return bus, nil
}

// startTimeout limits the wait for the server to listen for its peers.
const startTimeout = 5 * time.Second

// minStoreServers is the size of the smallest cluster that can hold a registry.
const minStoreServers = 3

// serverOptions returns the options of a server for its cluster and for clients that know the token.
func serverOptions(cluster bennunats.Cluster, token string) (*server.Options, error) {
	if cluster.Name == "" {
		return nil, errors.New("embedded: the cluster has no name")
	}
	host, port, err := hostPort(cluster.Listen)
	if err != nil {
		return nil, fmt.Errorf("embedded: listen address: %w", err)
	}
	routes := make([]*url.URL, 0, len(cluster.Peers))
	for _, peer := range cluster.Peers {
		if _, _, err := hostPort(peer); err != nil {
			return nil, fmt.Errorf("embedded: peer address: %w", err)
		}
		routes = append(routes, &url.URL{Scheme: "nats", Host: peer})
	}
	if cluster.StoreDir != "" {
		if cluster.Server == "" {
			return nil, errors.New("embedded: a server with a StoreDir needs a name in Server")
		}
		// NOTE: The NATS server takes the number of routes for the size of a new cluster. With fewer
		// of them, a large cluster could start as two separate ones.
		if servers := 1 + len(cluster.Peers); servers < minStoreServers {
			return nil, fmt.Errorf("embedded: a cluster with a StoreDir needs at least %d servers, not %d; list all the others in Peers", minStoreServers, servers)
		}
	}
	return &server.Options{
		// NOTE: With DontListen this server version starts no cluster listener, so the server
		// opens a loopback client port and Authorization closes it to other clients.
		Host:          "127.0.0.1",
		Port:          server.RANDOM_PORT,
		Authorization: token,
		NoLog:         true,
		NoSigs:        true,
		Cluster:       server.ClusterOpts{Name: cluster.Name, Host: host, Port: port},
		Routes:        routes,
		ServerName:    cluster.Server,
		JetStream:     cluster.StoreDir != "",
		StoreDir:      cluster.StoreDir,
	}, nil
}

// startFailure is a logger that keeps the server's last error, since Start returns none.
type startFailure struct {
	mu   sync.Mutex
	text string
}

func (f *startFailure) Errorf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.text = fmt.Sprintf(format, args...)
}

func (f *startFailure) Fatalf(format string, args ...any) { f.Errorf(format, args...) }
func (f *startFailure) Noticef(string, ...any)            {}
func (f *startFailure) Warnf(string, ...any)              {}
func (f *startFailure) Debugf(string, ...any)             {}
func (f *startFailure) Tracef(string, ...any)             {}

// suffix returns the error for the end of a message, or nothing.
func (f *startFailure) suffix() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.text == "" {
		return ""
	}
	return ": " + f.text
}

// hostPort splits an address of the form host:port, whose port is a number above zero.
func hostPort(address string) (string, int, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, err //nolint:wrapcheck // net names the address and its fault
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 {
		return "", 0, fmt.Errorf("address %s: the port is not a number above zero", address)
	}
	return host, port, nil
}
