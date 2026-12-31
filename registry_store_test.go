package bennunats_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	bennunats "github.com/bilus/bennu-nats"
	"github.com/bilus/bennu/pkg/bus"
)

var first, second = bus.PID{Node: "here", ID: 1}, bus.PID{Node: "there", ID: 2}

// addProcess registers the process under a free name.
func addProcess(t *testing.T, s *bennunats.RegistryStore, name string, process bus.PID) bus.Registration {
	t.Helper()
	r, added, err := s.AddProcess(t.Context(), name, process)
	if err != nil || !added || r.Name != name || r.Process != process {
		t.Fatalf("AddProcess(%s) = %v, %v, %v; want a registration of %v", name, r, added, err, process)
	}
	return r
}

func TestNewRegistryStore_waitsForThreeServers(t *testing.T) {
	t.Parallel()
	c := newCluster(t)
	c.start(t, 0)
	c.start(t, 1)
	b := c.dial(t, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := bennunats.NewRegistryStore(ctx, b); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewRegistryStore with two servers = %v; want %v", err, context.DeadlineExceeded)
	}
	opened := make(chan error, 1)
	go func() {
		_, err := bennunats.NewRegistryStore(t.Context(), b)
		opened <- err
	}()
	c.start(t, 2)
	select {
	case err := <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("NewRegistryStore did not return within 30 seconds of the third server's start")
	}
}

func TestNewRegistryStore_errors(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	c.newStore(t, 0, bennunats.WithTTL(time.Minute))
	closedBus := c.dial(t, 1)
	closedBus.Close()
	dialServer := func(jetStream bool) *bennunats.Bus {
		srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, NoLog: true, NoSigs: true, JetStream: jetStream, StoreDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		go srv.Start()
		t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
		if !srv.ReadyForConnections(5 * time.Second) {
			t.Fatal("the server did not start within 5 seconds")
		}
		b, err := bennunats.Dial(srv.ClientURL())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.Close)
		return b
	}
	for name, tc := range map[string]struct {
		bus   *bennunats.Bus
		ttl   time.Duration
		waits bool
		want  string
	}{
		"another TTL":  {c.dial(t, 1), 20 * time.Second, false, "the bucket bennu-nodes has a TTL of 1m0s, not 20s"},
		"no TTL":       {c.dial(t, 1), 0, false, "the TTL of a node is 0s, but must be positive"},
		"closed bus":   {closedBus, time.Minute, false, nats.ErrConnectionClosed.Error()},
		"no JetStream": {dialServer(false), time.Minute, true, "no 3 servers with JetStream"},
		"no cluster":   {dialServer(true), time.Minute, false, "replicas > 1 not supported in non-clustered mode"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if _, err := bennunats.NewRegistryStore(ctx, tc.bus, bennunats.WithTTL(tc.ttl)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewRegistryStore = %v; want an error with %q", err, tc.want)
			}
			if waited := ctx.Err() != nil; waited != tc.waits {
				t.Fatalf("NewRegistryStore waited until its context ended: %v; want %v", waited, tc.waits)
			}
		})
	}
}

func TestRegistryStore_changesPresentRegistrationAlone(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s, otherStore := c.newStore(t, 0), c.newStore(t, 1)
	original := addProcess(t, s, "door", first)
	if r, added, err := otherStore.AddProcess(t.Context(), "door", second); r != original || added || err != nil {
		t.Fatalf("AddProcess of a taken name = %v, %v, %v; want %v and false", r, added, err, original)
	}
	replacement, replaced, err := otherStore.ReplaceProcess(t.Context(), original, second)
	if err != nil || !replaced || replacement.Process != second || replacement.Revision <= original.Revision {
		t.Fatalf("ReplaceProcess = %v, %v, %v; want %v at a later revision", replacement, replaced, err, second)
	}
	withoutRevision := bus.Registration{Name: "door", Process: second, Revision: 0}
	for _, r := range []bus.Registration{original, withoutRevision} {
		if got, replaced, err := s.ReplaceProcess(t.Context(), r, first); replaced || err != nil {
			t.Fatalf("ReplaceProcess of %v = %v, %v, %v; want false", r, got, replaced, err)
		}
		if err := s.RemoveProcess(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	if r, _, err := s.AddProcess(t.Context(), "door", first); r != replacement || err != nil {
		t.Fatalf("after RemoveProcess of an old registration the name has %v, %v; want %v", r, err, replacement)
	}
	if err := s.RemoveProcess(t.Context(), replacement); err != nil {
		t.Fatal(err)
	}
	neverAdded := bus.Registration{Name: "window", Process: second, Revision: 0}
	for _, r := range []bus.Registration{replacement, withoutRevision, neverAdded} {
		if got, replaced, err := s.ReplaceProcess(t.Context(), r, first); replaced || err != nil {
			t.Fatalf("ReplaceProcess of the absent %v = %v, %v, %v; want false", r, got, replaced, err)
		}
	}
	addProcess(t, s, "door", first)
}

func TestRegistryStore_AddProcess_concurrentNodes(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	stores := []*bennunats.RegistryStore{c.newStore(t, 0), c.newStore(t, 1), c.newStore(t, 2)}
	for round := range 100 {
		name := fmt.Sprintf("door %d", round/2) // each second round takes a name that has just been removed
		var added [3]bool
		var registrations [3]bus.Registration
		var errs [3]error
		var wg sync.WaitGroup
		for i, s := range stores {
			wg.Go(func() {
				registrations[i], added[i], errs[i] = s.AddProcess(t.Context(), name, bus.PID{Node: "node", ID: uint64(i + 1)}) //nolint:gosec // i is small
			})
		}
		wg.Wait()
		if err := errors.Join(errs[:]...); err != nil {
			t.Fatal(err)
		}
		winner := slices.Index(added[:], true)
		if winner < 0 || slices.Contains(added[winner+1:], true) {
			t.Fatalf("round %d: AddProcess of three nodes returned %v; want one true", round, added)
		}
		for _, r := range registrations {
			if r != registrations[winner] {
				t.Fatalf("round %d: the nodes got %v; want the same registration", round, registrations)
			}
		}
		if err := stores[0].RemoveProcess(t.Context(), registrations[winner]); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRegistryStore_AddProcess_errors(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s := c.newStore(t, 0)
	longestName := strings.Repeat("k", 2048)
	for _, tc := range []struct {
		name    string
		process bus.PID
	}{{"", first}, {longestName + "k", first}, {strings.Repeat("/", 1000), first}, {"door", bus.PID{Node: "", ID: 0}}} {
		if r, added, err := s.AddProcess(t.Context(), tc.name, tc.process); err == nil {
			t.Fatalf("AddProcess(%.10q..., %v) = %v, %v; want an error", tc.name, tc.process, r, added)
		}
	}
	addProcess(t, s, longestName, first) // on the same connection
}

func TestRegistryStore_RenewNode(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s := c.newStore(t, 0, bennunats.WithTTL(2*time.Second))
	otherStore := c.newStore(t, 1, bennunats.WithTTL(2*time.Second))
	hasNode := func() bool {
		t.Helper()
		known, err := otherStore.HasNode(t.Context(), "here")
		if err != nil {
			t.Fatal(err)
		}
		return known
	}
	renew := func() {
		t.Helper()
		if err := s.RenewNode(t.Context(), "here"); err != nil {
			t.Fatal(err)
		}
	}
	if hasNode() {
		t.Fatal("the store has a node before its first RenewNode")
	}
	for range 3 {
		renew()
		time.Sleep(time.Second)
		if !hasNode() {
			t.Fatal("the store lost a renewed node before its TTL")
		}
	}
	assertEventually(t, func() bool { return !hasNode() }, "the node to expire")
	renew()
	if err := s.RemoveNode(t.Context(), "here"); err != nil {
		t.Fatal(err)
	}
	if hasNode() {
		t.Fatal("the store has a node after RemoveNode")
	}
}

// changeLog collects the changes that a watcher gets, one line each.
type changeLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *changeLog) NodeAdded(node string)   { l.add("node %s", node) }
func (l *changeLog) NodeRemoved(node string) { l.add("no node %s", node) }

func (l *changeLog) ProcessAdded(r bus.Registration) {
	l.add("%s=%s@%d", r.Name, r.Process, r.Revision)
}

func (l *changeLog) ProcessRemoved(name string, revision uint64) { l.add("no %s@%d", name, revision) }

func (l *changeLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *changeLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}

// watch starts a watch of the store and returns the log of its changes.
func watch(t *testing.T, s *bennunats.RegistryStore) (changes *changeLog, stop func()) {
	t.Helper()
	changes = new(changeLog)
	stop, err := s.Watch(changes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return changes, stop
}

// assertLines waits until the log has the lines, and fails the test when it has others.
func assertLines(t *testing.T, changes *changeLog, want ...string) {
	t.Helper()
	assertEventually(t, func() bool { return len(changes.snapshot()) >= len(want) }, "the changes %q", want)
	if got := changes.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("the watcher got %q; want %q", got, want)
	}
}

func renewNode(t *testing.T, s *bennunats.RegistryStore, node string) {
	t.Helper()
	if err := s.RenewNode(t.Context(), node); err != nil {
		t.Fatal(err)
	}
}

func TestRegistryStore_Watch(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s, otherStore := c.newStore(t, 0, bennunats.WithTTL(2*time.Second)), c.newStore(t, 1, bennunats.WithTTL(2*time.Second))
	renewNode(t, s, "here")
	anyText := "main.Counter/\u00e4 =1*>" // a name can have any text
	a, b := addProcess(t, s, anyText, first), addProcess(t, s, "b", first)
	changes, stop := watch(t, otherStore)
	present := []string{
		"node here", fmt.Sprintf("%s=<here.1>@%d", anyText, a.Revision), fmt.Sprintf("b=<here.1>@%d", b.Revision),
	}
	if got := changes.snapshot(); !slices.Equal(got, present) {
		t.Fatalf("Watch returned after %q; want %q", got, present)
	}
	renewNode(t, s, "here") // no change for a watcher
	replacement, _, err := s.ReplaceProcess(t.Context(), a, second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveProcess(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	all := append(present, fmt.Sprintf("%s=<there.2>@%d", anyText, replacement.Revision), fmt.Sprintf("no b@%d", replacement.Revision+1))
	assertLines(t, changes, all...)
	all = append(all, "no node here") // it expires
	assertLines(t, changes, all...)
	stop()
	addProcess(t, s, "c", first)
	time.Sleep(200 * time.Millisecond)
	assertLines(t, changes, all...)
}
