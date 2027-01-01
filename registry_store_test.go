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
	"github.com/nats-io/nats.go/jetstream"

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
		bus    *bennunats.Bus
		option bennunats.RegistryStoreOption
		waits  bool
		want   string
	}{
		"another TTL":     {c.dial(t, 1), bennunats.WithTTL(20 * time.Second), false, "the bucket bennu-nodes has a TTL of 1m0s, not 20s"},
		"no TTL":          {c.dial(t, 1), bennunats.WithTTL(0), false, "the TTL of a node is 0s, but must be positive"},
		"four copies":     {c.dial(t, 1), bennunats.WithCopies(4), false, "the number of copies is 4, but must be 3 or 5"},
		"no timeout":      {c.dial(t, 1), bennunats.WithAttemptTimeout(0), false, "the timeout of an attempt is 0s, but must be positive"},
		"no pause":        {c.dial(t, 1), bennunats.WithRetryPause(0), false, "the pause between attempts is 0s, but must be positive"},
		"closed bus":      {closedBus, bennunats.WithCopies(3), false, nats.ErrConnectionClosed.Error()},
		"no JetStream":    {dialServer(false), bennunats.WithCopies(3), true, "no 3 servers with JetStream"},
		"no five servers": {dialServer(false), bennunats.WithCopies(5), true, "no 5 servers with JetStream"},
		"no cluster":      {dialServer(true), bennunats.WithCopies(3), false, "replicas > 1 not supported in non-clustered mode"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if _, err := bennunats.NewRegistryStore(ctx, tc.bus, bennunats.WithTTL(time.Minute), tc.option); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewRegistryStore = %v; want an error with %q", err, tc.want)
			}
			if waited := ctx.Err() != nil; waited != tc.waits {
				t.Fatalf("NewRegistryStore waited until its context ended: %v; want %v", waited, tc.waits)
			}
		})
	}
}

func TestWithCopies_survivesLossOfTwoServers(t *testing.T) {
	t.Parallel()
	c := newClusterWithSize(t, 5)
	for i := range c.servers {
		c.start(t, i)
	}
	s := c.newStore(t, 0, bennunats.WithCopies(5))
	addProcess(t, s, "door", first)
	_, err := bennunats.NewRegistryStore(t.Context(), c.dial(t, 1))
	if want := "the bucket bennu-nodes has 5 copies, not 3"; err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("NewRegistryStore with 3 copies = %v; want an error with %q", err, want)
	}
	c.stop(3)
	c.stop(4)
	registerAfterLoss(t, s, "window", first)
	if r, added, err := s.AddProcess(t.Context(), "door", second); r.Process != first || added || err != nil {
		t.Fatalf("after the loss of two servers the name has %v, %v, %v; want %v", r, added, err, first)
	}
}

func TestNewRegistryStore_retries(t *testing.T) {
	t.Parallel()
	const long, short = time.Minute, 20 * time.Millisecond
	for name, tc := range map[string]struct {
		attemptTimeout, retryPause time.Duration
		repeats                    bool
	}{
		"short timeout and pause": {short, short, true},
		"long timeout":            {long, short, false},
		"long pause":              {short, long, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := startServer(t)
			// This subscriber stands in for a cluster without a leader: it takes each request and gives no answer.
			conn, err := nats.Connect(url)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			requests, err := conn.SubscribeSync("$JS.API.STREAM.CREATE.>")
			if err != nil {
				t.Fatal(err)
			}
			if err := conn.Flush(); err != nil {
				t.Fatal(err)
			}
			b, err := bennunats.Dial(url)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err = bennunats.NewRegistryStore(ctx, b, bennunats.WithAttemptTimeout(tc.attemptTimeout), bennunats.WithRetryPause(tc.retryPause))
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("NewRegistryStore = %v; want %v", err, context.DeadlineExceeded)
			}
			count, _, err := requests.Pending()
			if err != nil {
				t.Fatal(err)
			}
			if count == 0 || (count > 1) != tc.repeats {
				t.Fatalf("NewRegistryStore made %d attempts in one second; want more than one: %v", count, tc.repeats)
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

func TestRegistryStore_Watch_afterInterruption(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s, interruptedStore := c.newStore(t, 0), c.newStore(t, 2)
	renewNode(t, s, "here")
	renewNode(t, s, "there")
	addProcess(t, s, "kept", first)
	removedProcess, forgottenProcess := addProcess(t, s, "removed", first), addProcess(t, s, "forgotten", first)
	changes, _ := watch(t, interruptedStore)
	before := changes.snapshot()
	c.stop(2)
	// NATS forgets a watch after 30 seconds without a reader, and a removal after an hour.
	purgeKey(t, c, "bennu-names", "forgotten")
	purgeKey(t, c, "bennu-nodes", "there")
	assertEventually(t, func() bool { return s.RemoveProcess(t.Context(), removedProcess) == nil }, "a removal with two servers")
	addedProcess := addProcess(t, s, "added", second)
	c.start(t, 2)
	want := append(before, "no node there",
		fmt.Sprintf("no removed@%d", addedProcess.Revision-1), fmt.Sprintf("added=<there.2>@%d", addedProcess.Revision), "no forgotten")
	assertEventually(t, func() bool { return len(changes.snapshot()) >= len(want) }, "the changes %q", want)
	got := changes.snapshot()
	for i, line := range got {
		// NATS no longer knows the revision of this removal. The store has to pass a later one than the name's own.
		var revision uint64
		if _, err := fmt.Sscanf(line, "no forgotten@%d", &revision); err == nil && revision > forgottenProcess.Revision {
			got[i] = "no forgotten"
		}
	}
	slices.Sort(got) // the changes of nodes and of names arrive independently
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the watcher got %q; want %q", got, want)
	}
}

// The watches of a client can run on any server, not just on the one that it uses.
func TestRegistryStore_Watch_afterStopOfAnotherServer(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s := c.newStore(t, 0)
	var logs []*changeLog
	for range 8 {
		changes, _ := watch(t, s)
		logs = append(logs, changes)
	}
	stoppedServer := slices.IndexFunc(c.servers, func(srv *server.Server) bool {
		return srv != c.servers[0] && slices.Contains(watchServers(t, c, "bennu-names"), srv.Name())
	})
	if stoppedServer < 0 {
		t.Fatal("all eight watches run on the client's own server")
	}
	c.stop(stoppedServer)
	var registration bus.Registration
	assertEventually(t, func() bool {
		var err error
		registration, _, err = s.AddProcess(t.Context(), "door", first)
		return err == nil
	}, "a registration with two servers")
	for _, changes := range logs {
		assertLines(t, changes, fmt.Sprintf("door=<here.1>@%d", registration.Revision))
	}
}

func TestRegistryStore_Watch_afterLostMessage(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s := c.newStore(t, 0)
	for _, names := range [][]string{{"window"}, {"door", "gate"}} {
		b := c.dial(t, 1, nats.SetCustomDialer(badLossyDialer{subject: "$KV.bennu-names." + names[0]}))
		lossyStore, err := bennunats.NewRegistryStore(t.Context(), b)
		if err != nil {
			t.Fatal(err)
		}
		changes, _ := watch(t, lossyStore)
		want := changes.snapshot()
		for _, name := range names {
			want = append(want, fmt.Sprintf("%s=<here.1>@%d", name, addProcess(t, s, name, first).Revision))
		}
		assertLines(t, changes, want...)
	}
}

// The store knows its own registration from the server's reply, although its watch never tells of it.
func TestRegistryStore_Watch_removalAfterLostRegistration(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	s := openStore(t, c.dial(t, 1, nats.SetCustomDialer(badLossyDialer{subject: "$KV.bennu-names.door"})))
	changes, _ := watch(t, s)
	registration := addProcess(t, s, "door", first)
	if err := s.RemoveProcess(t.Context(), registration); err != nil {
		t.Fatal(err)
	}
	removal := fmt.Sprintf("no door@%d", registration.Revision+1)
	assertEventually(t, func() bool { return slices.Contains(changes.snapshot(), removal) }, "the change %q", removal)
}

// watchServers returns the names of the servers that run the watches of the bucket.
func watchServers(t *testing.T, c *cluster, bucket string) (names []string) {
	t.Helper()
	watches := openStream(t, c, bucket).ListConsumers(t.Context())
	for info := range watches.Info() {
		names = append(names, info.Cluster.Leader)
	}
	if err := watches.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

// openStream returns the stream behind the bucket, on a new connection to the first server.
func openStream(t *testing.T, c *cluster, bucket string) (stream jetstream.Stream) {
	t.Helper()
	conn, err := nats.Connect("nats://" + c.clients[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	assertEventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stream, err = js.Stream(ctx, "KV_"+bucket)
		return err == nil
	}, "the stream of %s", bucket)
	return stream
}

// purgeKey deletes the key and the watches of the bucket, without a trace.
func purgeKey(t *testing.T, c *cluster, bucket, key string) {
	t.Helper()
	stream := openStream(t, c, bucket)
	assertEventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		watches := stream.ConsumerNames(ctx)
		for name := range watches.Name() {
			if err := stream.DeleteConsumer(ctx, name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
				return false
			}
		}
		return watches.Err() == nil && stream.Purge(ctx, jetstream.WithPurgeSubject("$KV."+bucket+"."+key)) == nil
	}, "a purge of %s", key)
}
