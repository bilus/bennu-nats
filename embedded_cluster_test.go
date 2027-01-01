package bennunats_test

import (
	"context"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	bennunats "github.com/bilus/bennu-nats"
	"github.com/bilus/bennu/pkg/bus"
)

// embeddedCluster is a cluster of processes that each run their own server and store.
type embeddedCluster struct {
	dir       string
	addresses []string
	buses     []*bennunats.Bus
}

// startEmbeddedCluster returns a cluster whose three servers run.
func startEmbeddedCluster(t *testing.T) *embeddedCluster {
	t.Helper()
	c := &embeddedCluster{dir: t.TempDir(), addresses: nil, buses: make([]*bennunats.Bus, 3)}
	for range c.buses {
		c.addresses = append(c.addresses, loopbackAddress())
	}
	t.Cleanup(func() {
		for i := range c.buses {
			c.buses[i].Close()
			c.waitForStop(t, i)
		}
	})
	for i := range c.buses {
		c.serve(t, i)
	}
	return c
}

// serve runs the server i, with the files of its earlier run.
func (c *embeddedCluster) serve(t *testing.T, i int) {
	t.Helper()
	var peers []string
	for j, address := range c.addresses {
		if j != i {
			peers = append(peers, address)
		}
	}
	name := "app-" + strconv.Itoa(i)
	b, err := bennunats.Serve(bennunats.Cluster{
		Name: "test", Listen: c.addresses[i], Peers: peers, Server: name, StoreDir: filepath.Join(c.dir, name),
	})
	if err != nil {
		t.Fatal(err)
	}
	c.buses[i] = b
}

// stop ends the server i and waits until its address is free.
func (c *embeddedCluster) stop(t *testing.T, i int) {
	t.Helper()
	c.buses[i].Close()
	c.waitForStop(t, i)
}

func (c *embeddedCluster) waitForStop(t *testing.T, i int) {
	t.Helper()
	assertEventually(t, func() bool { return isFree(c.addresses[i]) }, "the end of server %d", i)
}

// registerAfterLoss registers the process with the servers that are left, which can take seconds to agree on a leader.
func registerAfterLoss(t *testing.T, s *bennunats.RegistryStore, name string, process bus.PID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		attempt, cancelAttempt := context.WithTimeout(ctx, 2*time.Second)
		r, _, err := s.AddProcess(attempt, name, process)
		cancelAttempt()
		if err == nil && r.Process == process {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("AddProcess(%s) = %v, %v for 30 seconds; want a registration of %v", name, r, err, process)
		}
	}
}

func TestServe_restartedServerHoldsRegistry(t *testing.T) {
	t.Parallel()
	c := startEmbeddedCluster(t)
	store := openStore(t, c.buses[0])
	addProcess(t, store, "door", first)
	c.stop(t, 2)
	registerAfterLoss(t, store, "window", first) // the server 2 misses it
	c.serve(t, 2)
	returnedStore := openStore(t, c.buses[2])
	c.stop(t, 1) // now each write needs the returned server
	registerAfterLoss(t, store, "gate", first)
	for _, name := range []string{"door", "window", "gate"} {
		if r, added, err := returnedStore.AddProcess(t.Context(), name, second); r.Process != first || added || err != nil {
			t.Fatalf("the returned server gives %s to %v, %v, %v; want %v", name, r, added, err, first)
		}
	}
}

func TestNewRegistryStore_answersFirstReadInNewCluster(t *testing.T) {
	t.Parallel()
	c := startEmbeddedCluster(t)
	// The processes open the store at the same time, since only the first ones can read too early.
	var wg sync.WaitGroup
	for i, b := range c.buses {
		wg.Go(func() {
			s, err := bennunats.NewRegistryStore(t.Context(), b)
			if err != nil {
				t.Errorf("process %d: %v", i, err)
				return
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err := s.HasNode(ctx, "n"); err != nil {
				t.Errorf("the first read of process %d: %v", i, err)
			}
		})
	}
	wg.Wait()
}

func TestServe_registryOutlivesAllServers(t *testing.T) {
	t.Parallel()
	c := startEmbeddedCluster(t)
	door := addProcess(t, openStore(t, c.buses[0]), "door", first)
	for i := range c.buses {
		c.stop(t, i)
	}
	for i := range c.buses {
		c.serve(t, i)
	}
	if r, added, err := openStore(t, c.buses[1]).AddProcess(t.Context(), "door", second); r != door || added || err != nil {
		t.Fatalf("after a restart of all servers the name has %v, %v, %v; want %v", r, added, err, door)
	}
}
