package bennunats_test

import (
	"testing"
	"time"

	bennunats "github.com/bilus/bennu-nats"
	"github.com/bilus/bennu/pkg/bus"
)

// registryNode is a node of a cluster of bennu applications.
type registryNode struct {
	bus.Registry
	connection *bennunats.Bus
	conflicts  chan bus.NameConflict
}

// joinRegistry starts a node that uses the server i and that expires two seconds after a crash.
func joinRegistry(t *testing.T, c *cluster, i int, node string) registryNode {
	t.Helper()
	n := registryNode{Registry: nil, connection: c.dial(t, i), conflicts: make(chan bus.NameConflict, 8)}
	store, err := bennunats.NewRegistryStore(t.Context(), n.connection, bennunats.WithTTL(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	n.Registry = bus.NetworkRegistry(store, bus.WithRefresh(300*time.Millisecond))
	leave, err := n.Join(node, func(conflict bus.NameConflict) { n.conflicts <- conflict })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(leave)
	return n
}

func (n registryNode) register(t *testing.T, name string, process bus.PID) (holder bus.PID) {
	t.Helper()
	holder, err := n.Register(t.Context(), name, process)
	if err != nil {
		t.Fatal(err)
	}
	return holder
}

// assertRegistered waits until the node finds the process under the name; the zero PID stands for a free name.
func (n registryNode) assertRegistered(t *testing.T, name string, want bus.PID) {
	t.Helper()
	assertEventually(t, func() bool {
		process, _, err := n.Whereis(t.Context(), name)
		return err == nil && process == want
	}, "%s to belong to %v", name, want)
}

func TestRegistryStore_networkRegistryGivesNameToOneProcess(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	here, there := joinRegistry(t, c, 0, "here"), joinRegistry(t, c, 1, "there")
	if got := here.register(t, "main.Counter/1", first); got != first {
		t.Fatalf("Register of a free name = %v; want %v", got, first)
	}
	if got := there.register(t, "main.Counter/1", second); got != first {
		t.Fatalf("Register of a taken name = %v; want %v", got, first)
	}
	here.assertRegistered(t, "main.Counter/1", first)
	there.assertRegistered(t, "main.Counter/1", first)
	if err := here.Unregister("main.Counter/1", first); err != nil {
		t.Fatal(err)
	}
	there.assertRegistered(t, "main.Counter/1", bus.PID{Node: "", ID: 0})
	if got := there.register(t, "main.Counter/1", second); got != second {
		t.Fatalf("Register of a name that is free again = %v; want %v", got, second)
	}
}

func TestRegistryStore_networkRegistryFreesNamesOfCrashedNode(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	here, there := joinRegistry(t, c, 0, "here"), joinRegistry(t, c, 1, "there")
	here.register(t, "main.Counter/1", first)
	there.assertRegistered(t, "main.Counter/1", first)
	here.connection.Close()
	assertEventually(t, func() bool { return there.register(t, "main.Counter/1", second) == second }, "the name of the crashed node")
	there.assertRegistered(t, "main.Counter/1", second)
}

func TestRegistryStore_networkRegistryAfterInterruption(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	here, there := joinRegistry(t, c, 2, "here"), joinRegistry(t, c, 1, "there")
	secondProcess := bus.PID{Node: "here", ID: 3}
	here.register(t, "taken", first)
	here.register(t, "kept", secondProcess)
	there.assertRegistered(t, "kept", secondProcess)
	c.stop(2)
	there.assertRegistered(t, "kept", bus.PID{Node: "", ID: 0}) // the node has expired
	assertEventually(t, func() bool {
		holder, err := there.Register(t.Context(), "taken", second)
		return err == nil && holder == second
	}, "the name of the interrupted node")
	c.start(t, 2)
	select {
	case got := <-here.conflicts:
		if want := (bus.NameConflict{Name: "taken", Loser: first, Winner: second}); got != want {
			t.Fatalf("the returned node got the conflict %v; want %v", got, want)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the returned node got no conflict within 20 seconds")
	}
	here.assertRegistered(t, "taken", second)
	there.assertRegistered(t, "kept", secondProcess)
}
