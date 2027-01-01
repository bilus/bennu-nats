package bennunats_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	bennunats "github.com/bilus/bennu-nats"
)

// startServer runs a NATS server inside the test and returns its address.
func startServer(t *testing.T) string {
	t.Helper()
	url, stop, err := runServer()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return url
}

// runServer runs a NATS server in this process and returns its address with the function that stops it.
func runServer() (url string, stop func(), err error) {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, NoLog: true, NoSigs: true})
	if err != nil {
		return "", nil, err //nolint:wrapcheck // a test helper
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		srv.Shutdown()
		return "", nil, errors.New("the NATS server did not start within 5 seconds")
	}
	return srv.ClientURL(), srv.Shutdown, nil
}

// Linux gives programs without a fixed port one from 32768, and macOS one from 49152.
// A server of a test can start late or again, so its port lies below both ranges.
const (
	firstTestPort = 20000
	testPortCount = 12000
)

// testPortOffset counts through the test ports, from a different one in each test process.
var testPortOffset = func() *atomic.Uint32 {
	var offset atomic.Uint32
	offset.Store(rand.Uint32N(testPortCount)) //nolint:gosec // the port is no secret
	return &offset
}()

// loopbackAddress returns a loopback address that no program listens at, a different one for each call.
func loopbackAddress() string {
	for range testPortCount {
		port := firstTestPort + testPortOffset.Add(1)%testPortCount
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		defer l.Close() //nolint:errcheck // the listener only checked the port
		return l.Addr().String()
	}
	panic("no loopback port is free")
}

// dial returns a bus on the server at url, with a channel of the payloads it receives for the subject.
func dial(t *testing.T, url, subject string) (*bennunats.Bus, <-chan string) {
	t.Helper()
	bus, err := bennunats.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bus.Close)
	return bus, received(t, bus, subject)
}

// received subscribes the bus to the subject and returns a channel of the payloads.
func received(t *testing.T, bus *bennunats.Bus, subject string) <-chan string {
	t.Helper()
	got := make(chan string, 8)
	unsubscribe, err := bus.Subscribe(subject, func(payload []byte) { got <- string(payload) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unsubscribe)
	return got
}

// next returns the next payload of the channel and fails the test after two seconds without one.
func next(t *testing.T, got <-chan string) string {
	t.Helper()
	select {
	case payload := <-got:
		return payload
	case <-time.After(2 * time.Second):
		t.Fatal("no payload arrived within 2 seconds")
		return ""
	}
}

func TestBus_Publish_reachesOtherBusesNotItself(t *testing.T) {
	url := startServer(t)
	first, atFirst := dial(t, url, "news")
	second, atSecond := dial(t, url, "news")
	_, atThird := dial(t, url, "news")
	if err := first.Publish("news", []byte("from first")); err != nil {
		t.Fatal(err)
	}
	if a, b := next(t, atSecond), next(t, atThird); a != "from first" || b != "from first" {
		t.Fatalf("the other buses received %q and %q; want the payload of the first", a, b)
	}
	// NOTE: The server preserves message order within a subject, so an echo of the first payload would arrive before this one.
	if err := second.Publish("news", []byte("from second")); err != nil {
		t.Fatal(err)
	}
	if got := next(t, atFirst); got != "from second" {
		t.Fatalf("the first bus received %q; want the payload of the second, not its own", got)
	}
}

func TestBus_Publish_keepsSubjectsWithAnyTextApart(t *testing.T) {
	url := startServer(t)
	sender, _ := dial(t, url, "unused")
	receiver, atCart := dial(t, url, "github.com/shop.CartEvents cart 1")
	atOther := received(t, receiver, "github.com/shop.CartEvents cart 2")
	atWildcard := received(t, receiver, "github.com/shop.CartEvents >")
	for _, subject := range []string{"github.com/shop.CartEvents cart 2", "github.com/shop.CartEvents cart 1"} {
		if err := sender.Publish(subject, []byte(subject)); err != nil {
			t.Fatal(err)
		}
	}
	if a, b := next(t, atOther), next(t, atCart); a != "github.com/shop.CartEvents cart 2" || b != "github.com/shop.CartEvents cart 1" {
		t.Fatalf("the subscriptions received %q and %q; want each subscription to receive its own subject's payload", a, b)
	}
	if len(atWildcard) != 0 || len(atCart) != 0 || len(atOther) != 0 {
		t.Fatalf("payloads arrived twice or at a subject that looks like a NATS wildcard")
	}
}

func TestBus_Subscribe_unsubscribeEndsDelivery(t *testing.T) {
	url := startServer(t)
	sender, _ := dial(t, url, "unused")
	receiver, kept := dial(t, url, "news")
	ended := make(chan string, 8)
	unsubscribe, err := receiver.Subscribe("news", func(payload []byte) { ended <- string(payload) })
	if err != nil {
		t.Fatal(err)
	}
	unsubscribe()
	if err := sender.Publish("news", []byte("late")); err != nil {
		t.Fatal(err)
	}
	if got := next(t, kept); got != "late" || len(ended) != 0 {
		t.Fatalf("the kept subscription received %q and the ended one %d payloads; want late and none", got, len(ended))
	}
}

func TestBus_Close_laterCallsReturnErrors(t *testing.T) {
	bus, _ := dial(t, startServer(t), "news")
	bus.Close()
	if err := bus.Publish("news", nil); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatalf("Publish after Close = %v; want %v", err, nats.ErrConnectionClosed)
	}
	if _, err := bus.Subscribe("news", func([]byte) {}); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatalf("Subscribe after Close = %v; want %v", err, nats.ErrConnectionClosed)
	}
}

func TestDial_errorWithoutServer(t *testing.T) {
	if bus, err := bennunats.Dial("nats://127.0.0.1:1", nats.Timeout(time.Second)); err == nil {
		bus.Close()
		t.Fatal("Dial of a port without a server returned no error")
	}
}

func TestRegisterServer_panicsOnSecondCall(t *testing.T) {
	// NOTE: The embedded package, imported by the examples, made the process's one registration.
	defer func() {
		if recover() == nil {
			t.Fatal("a second RegisterServer did not panic")
		}
	}()
	bennunats.RegisterServer(func(bennunats.Cluster) (*bennunats.Bus, error) { return nil, errors.New("unused") })
}

func TestRegisterServer_panicsWithoutFunction(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("RegisterServer without a function did not panic")
		}
	}()
	bennunats.RegisterServer(nil)
}
