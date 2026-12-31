package bennunats

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/bilus/bennu/pkg/bus"
)

// RegistryStore keeps the names of a cluster's actors in NATS, for bennu's bus.NetworkRegistry.
type RegistryStore struct {
	// nodes holds a key for each running node, which expires unless the node renews it.
	nodes *bucket
	// names maps the name of a process to its PID.
	names       *bucket
	nodeTTL     time.Duration
	openOptions openOptions
}

var _ bus.RegistryStore = (*RegistryStore)(nil)

// RegistryStoreOption configures NewRegistryStore.
type RegistryStoreOption func(*RegistryStore)

// NewRegistryStore returns the registry store of the applications on the bus's NATS account.
//
// The store needs a cluster of three NATS servers with JetStream, or five for WithCopies(5).
// NewRegistryStore waits for them until ctx ends.
func NewRegistryStore(ctx context.Context, b *Bus, opts ...RegistryStoreOption) (*RegistryStore, error) {
	s := &RegistryStore{nodes: nil, names: nil, nodeTTL: defaultNodeTTL, openOptions: defaultOpenOptions}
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

// WithCopies sets how many servers keep the store: 3, the default, or 5.
// The store survives the loss of one server with 3 copies, and of two with 5.
// It must be the same in every process.
func WithCopies(count int) RegistryStoreOption {
	return func(s *RegistryStore) { s.openOptions.copies = count }
}

// WithAttemptTimeout limits each attempt of NewRegistryStore to open the store; the default is 2 seconds.
// With a timeout shorter than the servers' answer, no attempt succeeds.
func WithAttemptTimeout(timeout time.Duration) RegistryStoreOption {
	return func(s *RegistryStore) { s.openOptions.attemptTimeout = timeout }
}

// WithRetryPause sets the time between two attempts of NewRegistryStore; the default is 100 milliseconds.
func WithRetryPause(pause time.Duration) RegistryStoreOption {
	return func(s *RegistryStore) { s.openOptions.retryPause = pause }
}

// RenewNode implements bus.RegistryStore.
func (s *RegistryStore) RenewNode(ctx context.Context, node string) error {
	key, err := encodeKey(node)
	if err == nil {
		_, err = s.nodes.Put(ctx, key, nil)
	}
	return wrapError("renew the node", node, err)
}

// RemoveNode implements bus.RegistryStore.
func (s *RegistryStore) RemoveNode(ctx context.Context, node string) error {
	key, err := encodeKey(node)
	if err == nil {
		err = s.nodes.Purge(ctx, key, jetstream.PurgeTTL(markerTTL))
	}
	return wrapError("remove the node", node, err)
}

// HasNode implements bus.RegistryStore.
func (s *RegistryStore) HasNode(ctx context.Context, node string) (bool, error) {
	key, err := encodeKey(node)
	if err == nil {
		_, err = s.nodes.Get(ctx, key)
	}
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, wrapError("look up the node", node, err)
}

// NodeTTL implements bus.RegistryStore.
func (s *RegistryStore) NodeTTL() time.Duration { return s.nodeTTL }

// AddProcess implements bus.RegistryStore.
func (s *RegistryStore) AddProcess(ctx context.Context, name string, process bus.PID) (r bus.Registration, added bool, err error) {
	r, added, err = s.addProcess(ctx, name, process)
	return r, added, wrapError("add the process", name, err)
}

// ReplaceProcess implements bus.RegistryStore.
func (s *RegistryStore) ReplaceProcess(ctx context.Context, old bus.Registration, process bus.PID) (r bus.Registration, replaced bool, err error) {
	r, replaced, err = s.replaceProcess(ctx, old, process)
	return r, replaced, wrapError("replace the process", old.Name, err)
}

// RemoveProcess implements bus.RegistryStore.
func (s *RegistryStore) RemoveProcess(ctx context.Context, r bus.Registration) error {
	return wrapError("remove the process", r.Name, s.removeProcess(ctx, r))
}

// Watch implements bus.RegistryStore.
func (s *RegistryStore) Watch(w bus.RegistryWatcher) (stop func(), err error) {
	ctx, cancel := context.WithCancel(context.Background())
	// The nodes go first, so the watcher knows the node of each present process.
	err = s.nodes.watch(ctx, func(c change) {
		switch {
		case c.isRemoval:
			w.NodeRemoved(c.name)
		case c.isNew: // and no renewal
			w.NodeAdded(c.name)
		}
	})
	if err == nil {
		err = s.names.watch(ctx, func(c change) { passProcess(w, c) })
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("bennunats: registry store: watch: %w", err)
	}
	return cancel, nil
}

const (
	defaultNodeTTL = 30 * time.Second
	// markerTTL is the time for which a bucket remembers a removed key. A watcher that
	// a longer partition between the servers has cut off can miss the removal.
	markerTTL = time.Hour
)

var defaultOpenOptions = openOptions{copies: 3, attemptTimeout: 2 * time.Second, retryPause: 100 * time.Millisecond}

var errNoProcess = errors.New("no process given")

func (s *RegistryStore) openBuckets(ctx context.Context, b *Bus) (err error) {
	if s.nodeTTL <= 0 {
		return fmt.Errorf("the TTL of a node is %v, but must be positive", s.nodeTTL)
	}
	if err := s.openOptions.validate(); err != nil {
		return err
	}
	if s.nodes, err = openBucket(ctx, b.conn, "bennu-nodes", s.nodeTTL, s.openOptions); err != nil {
		return err
	}
	s.names, err = openBucket(ctx, b.conn, "bennu-names", neverExpires, s.openOptions)
	return err
}

func (s *RegistryStore) addProcess(ctx context.Context, name string, process bus.PID) (bus.Registration, bool, error) {
	key, value, err := encodeRegistration(name, process)
	if err != nil {
		return bus.Registration{}, false, err
	}
	for {
		revision, err := s.names.Create(ctx, key, value)
		if err == nil {
			return bus.Registration{Name: name, Process: process, Revision: revision}, true, nil
		}
		if !isConflict(err) {
			return bus.Registration{}, false, err //nolint:wrapcheck // AddProcess names the operation
		}
		entry, err := s.names.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue // another node has removed the name in the meantime
		}
		if err != nil {
			return bus.Registration{}, false, err //nolint:wrapcheck // AddProcess names the operation
		}
		r, err := decodeRegistration(name, entry.Value(), entry.Revision())
		return r, false, err
	}
}

func (s *RegistryStore) replaceProcess(ctx context.Context, old bus.Registration, process bus.PID) (r bus.Registration, replaced bool, err error) {
	key, value, err := encodeRegistration(old.Name, process)
	// NOTE: For jetstream's Update, revision 0 stands for an absent key.
	if err != nil || old.Revision == 0 {
		return r, false, err
	}
	revision, err := s.names.Update(ctx, key, value, old.Revision)
	if isConflict(err) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err //nolint:wrapcheck // ReplaceProcess names the operation
	}
	return bus.Registration{Name: old.Name, Process: process, Revision: revision}, true, nil
}

func (s *RegistryStore) removeProcess(ctx context.Context, r bus.Registration) error {
	key, err := encodeKey(r.Name)
	// NOTE: For jetstream's Purge, revision 0 stands for any revision.
	if err != nil || r.Revision == 0 {
		return err
	}
	err = s.names.Purge(ctx, key, jetstream.LastRevision(r.Revision), jetstream.PurgeTTL(markerTTL))
	if isConflict(err) {
		return nil
	}
	return err //nolint:wrapcheck // RemoveProcess names the operation
}

// wrapError adds the operation and the name of its node or process to an error, and returns nil for none.
func wrapError(operation, name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("bennunats: registry store: %s %q: %w", operation, name, err)
}

// encodeRegistration returns the key and the value that register the process under the name.
func encodeRegistration(name string, process bus.PID) (key string, value []byte, err error) {
	if process.IsZero() {
		return "", nil, errNoProcess
	}
	if key, err = encodeKey(name); err != nil {
		return "", nil, err
	}
	value, err = process.MarshalText()
	return key, value, err //nolint:wrapcheck // the caller names the operation
}

func decodeRegistration(name string, value []byte, revision uint64) (bus.Registration, error) {
	r := bus.Registration{Name: name, Process: bus.PID{}, Revision: revision}
	if err := r.Process.UnmarshalText(value); err != nil {
		return bus.Registration{}, err //nolint:wrapcheck // the error shows the value
	}
	if r.Process.IsZero() {
		return bus.Registration{}, errNoProcess
	}
	return r, nil
}
