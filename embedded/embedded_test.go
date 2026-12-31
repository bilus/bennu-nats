package embedded_test

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bennunats "github.com/bilus/bennu-nats"
	_ "github.com/bilus/bennu-nats/embedded"
)

// freeAddress returns a loopback address that no program listens at.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // the listener only reserved the port
	return l.Addr().String()
}

// serve starts a server of the cluster "test" and returns its bus and closes it in the test's cleanup.
func serve(t *testing.T, listen string, peers ...string) *bennunats.Bus {
	t.Helper()
	bus, err := bennunats.Serve(bennunats.Cluster{Name: "test", Listen: listen, Peers: peers, Server: "", StoreDir: ""})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bus.Close)
	return bus
}

// received subscribes the bus to the subject and returns a channel of the payloads.
func received(t *testing.T, bus *bennunats.Bus, subject string) <-chan string {
	t.Helper()
	got := make(chan string, 1024)
	unsubscribe, err := bus.Subscribe(subject, func(payload []byte) { got <- string(payload) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unsubscribe)
	return got
}

// publishUntilReceived publishes the payload repeatedly until got receives a copy.
// NOTE: The servers join in the background, so the first payloads may reach nobody.
func publishUntilReceived(t *testing.T, from *bennunats.Bus, subject, payload string, got <-chan string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		if err := from.Publish(subject, []byte(payload)); err != nil {
			t.Fatal(err)
		}
		select {
		case arrived := <-got:
			// An earlier call's repeated payloads may still arrive here.
			if arrived == payload {
				return
			}
		case <-deadline:
			t.Fatalf("no copy of %q arrived within 10 seconds", payload)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestServe_busesOfPeersExchangeMessages(t *testing.T) {
	first, second, third := freeAddress(t), freeAddress(t), freeAddress(t)
	a := serve(t, first)
	b := serve(t, second, first)
	c := serve(t, third, first)
	atA, atB, atC := received(t, a, "news"), received(t, b, "news"), received(t, c, "news")
	publishUntilReceived(t, a, "news", "from a", atB)
	publishUntilReceived(t, b, "news", "from b", atA)
	// The second and third servers name the first alone and still reach each other.
	publishUntilReceived(t, c, "news", "from c", atB)
	publishUntilReceived(t, b, "news", "to c", atC)
}

func TestServe_closedBusFreesListenAddress(t *testing.T) {
	address := freeAddress(t)
	bus, err := bennunats.Serve(bennunats.Cluster{Name: "test", Listen: address, Peers: nil, Server: "", StoreDir: ""})
	if err != nil {
		t.Fatal(err)
	}
	bus.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		l, err := net.Listen("tcp", address)
		if err == nil {
			_ = l.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the address %s is still taken after Close: %v", address, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestServe_errorWhenListenAddressTaken(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // the test ends here
	bus, err := bennunats.Serve(bennunats.Cluster{Name: "test", Listen: l.Addr().String(), Peers: nil, Server: "", StoreDir: ""})
	if err == nil {
		bus.Close()
		t.Fatal("Serve at a taken address returned no error")
	}
}

func TestServe_errorOnIncompleteCluster(t *testing.T) {
	cases := map[string]struct {
		cluster bennunats.Cluster
		want    string
	}{
		"no name":                   {bennunats.Cluster{Name: "", Listen: "127.0.0.1:6222", Peers: nil, Server: "", StoreDir: ""}, "the cluster has no name"},
		"listen without port":       {bennunats.Cluster{Name: "test", Listen: "127.0.0.1", Peers: nil, Server: "", StoreDir: ""}, "listen address"},
		"listen at port zero":       {bennunats.Cluster{Name: "test", Listen: "127.0.0.1:0", Peers: nil, Server: "", StoreDir: ""}, "the port is not a number above zero"},
		"peer without port":         {bennunats.Cluster{Name: "test", Listen: "127.0.0.1:6222", Peers: []string{"app-2.internal"}, Server: "", StoreDir: ""}, "peer address"},
		"store without server name": {bennunats.Cluster{Name: "test", Listen: "127.0.0.1:6222", Peers: []string{"app-1:6222", "app-2:6222"}, Server: "", StoreDir: t.TempDir()}, "needs a name in Server"},
		"store with one peer":       {bennunats.Cluster{Name: "test", Listen: "127.0.0.1:6222", Peers: []string{"app-1:6222"}, Server: "app-0", StoreDir: t.TempDir()}, "needs all its peers, at least 2, not 1"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			bus, err := bennunats.Serve(c.cluster)
			if err == nil {
				bus.Close()
				t.Fatal("Serve returned no error")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Serve = %v; want an error with %q", err, c.want)
			}
		})
	}
}

func TestServe_errorNamesCauseInStoreDir(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	peers := []string{freeAddress(t), freeAddress(t)}
	bus, err := bennunats.Serve(bennunats.Cluster{Name: "test", Listen: freeAddress(t), Peers: peers, Server: "app-0", StoreDir: file})
	if err == nil {
		bus.Close()
		t.Fatal("Serve with a file for its StoreDir returned no error")
	}
	if want := "Can't start JetStream"; !strings.Contains(err.Error(), want) {
		t.Fatalf("Serve = %v; want an error with %q", err, want)
	}
}
