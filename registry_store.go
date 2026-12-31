package bennunats

import (
	"context"
	"fmt"
	"time"
)

// RegistryStore keeps the names of a cluster's actors in NATS, for bennu's bus.NetworkRegistry.
type RegistryStore struct {
	// nodes holds a key for each running node, which expires unless the node renews it.
	nodes *bucket
	// names maps the name of a process to its PID.
	names   *bucket
	nodeTTL time.Duration
}

// RegistryStoreOption configures NewRegistryStore.
type RegistryStoreOption func(*RegistryStore)

// NewRegistryStore returns the registry store of the applications on the bus's NATS account.
//
// The store needs a cluster of three NATS servers with JetStream, or more. NewRegistryStore
// waits for them until ctx ends.
func NewRegistryStore(ctx context.Context, b *Bus, opts ...RegistryStoreOption) (*RegistryStore, error) {
	s := &RegistryStore{nodes: nil, names: nil, nodeTTL: defaultNodeTTL}
	for _, opt := range opts {
		opt(s)
	}
	if err := s.openBuckets(ctx, b); err != nil {
		return nil, fmt.Errorf("bennunats: registry store: %w", err)
	}
	return s, nil
}

// WithTTL sets how long a crashed node keeps its names; the default is 30 seconds.
// It must be the same in every process.
func WithTTL(ttl time.Duration) RegistryStoreOption {
	return func(s *RegistryStore) { s.nodeTTL = ttl }
}

// NodeTTL implements bus.RegistryStore.
func (s *RegistryStore) NodeTTL() time.Duration { return s.nodeTTL }

const (
	defaultNodeTTL = 30 * time.Second
	// markerTTL is the time for which a bucket remembers a removed key. A watcher that
	// a longer partition between the servers has cut off can miss the removal.
	markerTTL = time.Hour
)

func (s *RegistryStore) openBuckets(ctx context.Context, b *Bus) (err error) {
	if s.nodeTTL <= 0 {
		return fmt.Errorf("the TTL of a node is %v, but must be positive", s.nodeTTL)
	}
	if s.nodes, err = openBucket(ctx, b.conn, "bennu-nodes", s.nodeTTL); err != nil {
		return err
	}
	s.names, err = openBucket(ctx, b.conn, "bennu-names", neverExpires)
	return err
}
