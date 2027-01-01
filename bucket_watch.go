package bennunats

import (
	"context"
	"errors"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/bilus/bennu/pkg/bus"
)

// change is a write of a key or its removal, also by expiry.
type change struct {
	name      string
	value     []byte
	revision  uint64
	isRemoval bool
	// isNew marks the write of a key that was absent before.
	isNew bool
}

const (
	// watchHeartbeat is the time between two signs of life from the server behind a watch.
	// The watch moves to another server after two missing ones.
	watchHeartbeat = time.Second
	// reopenPause is the time between two attempts to open a watch again.
	reopenPause = 100 * time.Millisecond
	// watchTimeout limits the wait for a new consumer.
	watchTimeout = 5 * time.Second
	// consumerTTL is the time after which a server forgets a watch that nobody reads.
	consumerTTL = 30 * time.Second
)

var (
	errMissedMessage = errors.New("a change was lost on the way")
	errNoHeartbeat   = errors.New("the server sends no heartbeats")
)

// watch passes the present keys to the function, then returns, and passes each later change until ctx ends.
func (b *bucket) watch(ctx context.Context, onChange func(change)) error {
	w := &bucketWatch{bucket: b, onChange: onChange, revisions: map[string]uint64{}, lastRevision: 0, isStarted: false}
	c, err := w.open(ctx)
	if err != nil {
		return err
	}
	w.isStarted = true
	go func() {
		for c != nil {
			err := w.passChanges(ctx, c)
			c = w.reopen(ctx, err)
		}
	}()
	return nil
}

// bucketWatch passes each change of a bucket once and in order, although its consumers can fail.
type bucketWatch struct {
	bucket   *bucket
	onChange func(change)
	// revisions holds the present keys, as far as onChange knows them.
	revisions map[string]uint64
	// lastRevision is the newest one that the watch has received.
	lastRevision uint64
	// isStarted is true once onChange has the keys that were present at the start.
	isStarted bool
}

// open starts a consumer and passes on the bucket's present state, as far as it is new.
func (w *bucketWatch) open(ctx context.Context) (*consumer, error) {
	c, err := w.bucket.startConsumer(ctx)
	if err != nil {
		return nil, err
	}
	if err := w.passPresentState(ctx, c); err != nil {
		c.stop()
		return nil, err
	}
	return c, nil
}

func (w *bucketWatch) passPresentState(ctx context.Context, c *consumer) error {
	for pendingCount := c.pendingCount; pendingCount > 0; {
		m, err := c.nextMessage(ctx)
		if err != nil {
			return err
		}
		w.receive(m)
		pendingCount = m.pendingCount
	}
	return w.passMissedRemovals(ctx)
}

// reopen tries open until it succeeds, and returns nil once ctx has ended or the bus is closed.
func (w *bucketWatch) reopen(ctx context.Context, cause error) *consumer {
	for logged := false; ; {
		if ctx.Err() != nil || w.bucket.conn.IsClosed() {
			return nil
		}
		c, err := w.open(ctx)
		if err == nil {
			return c
		}
		if !logged && ctx.Err() == nil {
			log.Printf("bennunats: the registry store has lost the watch of %s (%v) and tries again: %v", w.bucket.Bucket(), cause, err)
			logged = true
		}
		select {
		case <-ctx.Done():
		case <-time.After(reopenPause):
		}
	}
}

// passChanges passes the changes on until the consumer fails or ctx ends.
func (w *bucketWatch) passChanges(ctx context.Context, c *consumer) error {
	defer c.stop()
	for {
		m, err := c.nextMessage(ctx)
		if err != nil {
			return err
		}
		w.receive(m)
	}
}

// receive passes the message on, unless an earlier consumer has delivered it.
func (w *bucketWatch) receive(m message) {
	if m.revision <= w.lastRevision {
		return
	}
	w.lastRevision = m.revision
	_, isKnown := w.revisions[m.key]
	if m.isRemoval {
		delete(w.revisions, m.key)
	} else {
		w.revisions[m.key] = m.revision
	}
	// The caller knows its own write from the server's reply, so a removal matters although the watch missed the write.
	if isKnown || !m.isRemoval || w.isStarted {
		w.passKey(m.key, change{name: "", value: m.value, revision: m.revision, isRemoval: m.isRemoval, isNew: !isKnown})
	}
}

// passMissedRemovals passes on the removal of each known key that the bucket no longer remembers.
// The consumer does not tell of these, and can itself read an old copy that still has the keys.
func (w *bucketWatch) passMissedRemovals(ctx context.Context) error {
	leaderKeys, err := w.bucket.keys(ctx)
	if err != nil {
		return err
	}
	for key, revision := range w.revisions {
		if _, ok := leaderKeys[key]; ok {
			continue
		}
		delete(w.revisions, key)
		// The removal's own revision is lost. It was later than the key's last write.
		w.passKey(key, change{name: "", value: nil, revision: max(w.lastRevision, revision+1), isRemoval: true, isNew: false})
	}
	return nil
}

// passKey passes on a change of the key under its decoded name.
func (w *bucketWatch) passKey(key string, c change) {
	name, err := decodeKey(key)
	if err != nil {
		log.Printf("bennunats: the registry store ignores the key %s of %s: %v", key, w.bucket.Bucket(), err)
		return
	}
	c.name = name
	w.onChange(c)
}

// consumer reads the newest message of each key, then each later one.
type consumer struct {
	messages *nats.Subscription
	prefix   string
	// pendingCount is the number of messages at the consumer's start.
	pendingCount uint64
	// messageCount is the number of messages so far.
	messageCount uint64
}

// message is a write of a key or the marker of its removal.
type message struct {
	key       string
	value     []byte
	revision  uint64
	isRemoval bool
	// pendingCount is the number of messages that follow at present.
	pendingCount uint64
}

// startConsumer creates a consumer that sends its messages and heartbeats to the bus's connection.
//
// The bucket's own Watch takes more than ten seconds to notice that its server has stopped.
func (b *bucket) startConsumer(ctx context.Context) (*consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, watchTimeout)
	defer cancel()
	inbox := b.conn.NewInbox()
	messages, err := b.conn.SubscribeSync(inbox)
	if err != nil {
		return nil, err //nolint:wrapcheck // Watch names the operation
	}
	prefix := subjectPrefix(b.Bucket())
	c, err := b.stream.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
		DeliverSubject:    inbox,
		DeliverPolicy:     jetstream.DeliverLastPerSubjectPolicy,
		FilterSubject:     prefix + ">",
		AckPolicy:         jetstream.AckNonePolicy,
		IdleHeartbeat:     watchHeartbeat,
		InactiveThreshold: consumerTTL,
		Replicas:          1,
		MemoryStorage:     true,
	})
	if err != nil {
		_ = messages.Unsubscribe()
		return nil, err //nolint:wrapcheck // Watch names the operation
	}
	return &consumer{messages: messages, prefix: prefix, pendingCount: c.CachedInfo().NumPending, messageCount: 0}, nil
}

func (c *consumer) stop() { _ = c.messages.Unsubscribe() }

// nextMessage waits for the next message, until ctx ends or two heartbeats are missing.
func (c *consumer) nextMessage(ctx context.Context) (message, error) {
	for {
		msg, err := c.nextNATSMessage(ctx)
		if err != nil {
			return message{key: "", value: nil, revision: 0, isRemoval: false, pendingCount: 0}, err
		}
		if msg.Header.Get("Status") == "" {
			return c.decodeMessage(msg)
		}
		// A heartbeat tells the number of the last message, so a lost one shows without a later one.
		if lastMessage := msg.Header.Get("Nats-Last-Consumer"); lastMessage != strconv.FormatUint(c.messageCount, 10) {
			return message{key: "", value: nil, revision: 0, isRemoval: false, pendingCount: 0}, errMissedMessage
		}
	}
}

func (c *consumer) nextNATSMessage(ctx context.Context) (*nats.Msg, error) {
	heartbeatCtx, cancel := context.WithTimeout(ctx, 2*watchHeartbeat+watchHeartbeat/2)
	defer cancel()
	msg, err := c.messages.NextMsgWithContext(heartbeatCtx)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return nil, errNoHeartbeat
	}
	return msg, err //nolint:wrapcheck // Watch names the operation
}

func (c *consumer) decodeMessage(msg *nats.Msg) (m message, err error) {
	metadata, err := msg.Metadata()
	if err != nil {
		return m, err //nolint:wrapcheck // Watch names the operation
	}
	c.messageCount++
	if metadata.Sequence.Consumer != c.messageCount {
		return m, errMissedMessage
	}
	return message{
		key:          strings.TrimPrefix(msg.Subject, c.prefix),
		value:        msg.Data,
		revision:     metadata.Sequence.Stream,
		isRemoval:    msg.Header.Get("KV-Operation") != "" || msg.Header.Get(jetstream.MarkerReasonHeader) != "",
		pendingCount: metadata.NumPending,
	}, nil
}

// passProcess tells the watcher of a change in the bucket of names.
func passProcess(w bus.RegistryWatcher, c change) {
	if c.isRemoval {
		w.ProcessRemoved(c.name, c.revision)
		return
	}
	r, err := decodeRegistration(c.name, c.value, c.revision)
	if err != nil {
		log.Printf("bennunats: the registry store ignores the process of %q: %v", c.name, err)
		return
	}
	w.ProcessAdded(r)
}
