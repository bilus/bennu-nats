package bennunats_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	bennunats "github.com/bilus/bennu-nats"
)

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
