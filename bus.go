// Package bennunats connects the processes of a bennu application over NATS.
//
// Dial and Serve return the bus for topics and for calls to actors. NewRegistryStore
// also gives an actor one name in the whole cluster.
package bennunats

import (
	"encoding/base64"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
)

// Bus is a transport for bennu's bus.Network on one NATS connection.
type Bus struct {
	conn *nats.Conn
}

// Dial returns a bus on the NATS server at url; opts configure the connection.
func Dial(url string, opts ...nats.Option) (*Bus, error) {
	// NOTE: bus.Transport forbids delivery of a connection's own messages, so the server withholds them.
	conn, err := nats.Connect(url, append(slices.Clone(opts), nats.NoEcho())...)
	if err != nil {
		return nil, fmt.Errorf("bennunats: dial %s: %w", url, err)
	}
	return &Bus{conn: conn}, nil
}

// Publish sends the payload to the subject's subscribers on the other connections.
func (b *Bus) Publish(subject string, payload []byte) error {
	if err := b.conn.Publish(natsSubject(subject), payload); err != nil {
		return fmt.Errorf("bennunats: publish: %w", err)
	}
	return nil
}

// Subscribe calls deliver for each payload published to the subject by another connection.
func (b *Bus) Subscribe(subject string, deliver func(payload []byte)) (unsubscribe func(), err error) {
	sub, err := b.conn.Subscribe(natsSubject(subject), func(m *nats.Msg) { deliver(m.Data) })
	if err != nil {
		return nil, fmt.Errorf("bennunats: subscribe: %w", err)
	}
	// Return only after the server has confirmed the subscription.
	if err := b.conn.FlushTimeout(subscribeTimeout); err != nil {
		_ = sub.Unsubscribe()
		return nil, fmt.Errorf("bennunats: subscribe: %w", err)
	}
	return func() { _ = sub.Unsubscribe() }, nil
}

// Close ends the connection; later calls of Publish and Subscribe return an error.
func (b *Bus) Close() { b.conn.Close() }

// subscribeTimeout limits the wait for the server to confirm a new subscription.
const subscribeTimeout = 2 * time.Second

// natsSubject returns the NATS subject of a bennu subject, which may hold any text.
func natsSubject(subject string) string {
	return "bennu." + base64.RawURLEncoding.EncodeToString([]byte(subject))
}
