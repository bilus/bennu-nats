package bennunats_test

import (
	"context"
	"fmt"
	"log"
	"time"

	bennunats "github.com/bilus/bennu-nats"
	_ "github.com/bilus/bennu-nats/embedded"
	"github.com/bilus/bennu/pkg/bus"
)

// Every process connects to one NATS server or cluster that runs apart from the
// application, at an address such as "nats://nats.internal:4222".
func ExampleDial() {
	// A server inside this example stands in for your own.
	url, stop, err := runServer()
	if err != nil {
		log.Fatal(err)
	}
	defer stop()

	// Each of two processes dials once.
	sender, err := bennunats.Dial(url)
	if err != nil {
		log.Fatal(err)
	}
	defer sender.Close()
	receiver, err := bennunats.Dial(url)
	if err != nil {
		log.Fatal(err)
	}
	defer receiver.Close()

	// bennu does this part when the bus is given to it:
	//
	//	app := bennu.NewApp(bennu.WithBus(bus.Network(sender)))
	got := make(chan string, 1)
	unsubscribe, err := receiver.Subscribe("news", func(payload []byte) { got <- string(payload) })
	if err != nil {
		log.Fatal(err)
	}
	defer unsubscribe()
	if err := sender.Publish("news", []byte("hello")); err != nil {
		log.Fatal(err)
	}
	fmt.Println(<-got)
	// Output: hello
}

// With a registry store, an actor's name belongs to one actor in the whole cluster.
// The NATS servers need JetStream, and there must be three of them or more.
func ExampleNewRegistryStore() {
	b, err := bennunats.Dial("nats://nats.internal:4222")
	if err != nil {
		log.Fatal(err)
	}
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	store, err := bennunats.NewRegistryStore(ctx, b)
	if err != nil {
		log.Fatal(err)
	}

	// The application takes both, and the program calls app.Stop before b.Close:
	//
	//	app, err := bennu.NewApp(bennu.WithBus(bus.Network(b)), bennu.WithRegistry(registry))
	registry := bus.NetworkRegistry(store)
	_ = registry
}

// Each process runs its own NATS server, so the application needs no separate one.
// In production Listen is an address such as "0.0.0.0:6222" and Peers names another process.
func ExampleServe() {
	first, second := loopbackAddress(), loopbackAddress()

	// Each of two processes serves once; the second names the first as its peer.
	sender, err := bennunats.Serve(bennunats.Cluster{Name: "counters", Listen: first, Peers: nil, Server: "", StoreDir: ""})
	if err != nil {
		log.Fatal(err)
	}
	defer sender.Close()
	receiver, err := bennunats.Serve(bennunats.Cluster{Name: "counters", Listen: second, Peers: []string{first}, Server: "", StoreDir: ""})
	if err != nil {
		log.Fatal(err)
	}
	defer receiver.Close()

	// bennu does this part when the bus is given to it:
	//
	//	app := bennu.NewApp(bennu.WithBus(bus.Network(sender)))
	got := make(chan string, 1)
	unsubscribe, err := receiver.Subscribe("news", func(payload []byte) {
		select {
		case got <- string(payload):
		default:
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	defer unsubscribe()

	// The servers join in the background, so the first messages may reach nobody.
	deadline := time.After(10 * time.Second)
	for {
		if err := sender.Publish("news", []byte("hello")); err != nil {
			log.Fatal(err)
		}
		select {
		case payload := <-got:
			fmt.Println(payload)
			return
		case <-deadline:
			log.Fatal("the servers did not join within 10 seconds")
		case <-time.After(20 * time.Millisecond):
		}
	}
	// Output: hello
}
