package bennunats_test

import (
	"fmt"
	"log"

	bennunats "github.com/bilus/bennu-nats"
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
