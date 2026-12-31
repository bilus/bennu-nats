package bennunats

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// bucket is a NATS key-value bucket with a copy on three servers.
type bucket struct {
	jetstream.KeyValue
	stream jetstream.Stream
	conn   *nats.Conn
}

const (
	// copyCount is the number of servers that store a bucket. Its writes need two of them.
	copyCount = 3
	// neverExpires is the TTL of a bucket that keeps its keys until their removal.
	neverExpires time.Duration = 0
	// attemptTimeout limits one attempt to open a bucket. A cluster without a leader leaves a request unanswered.
	attemptTimeout = 2 * time.Second
	// retryPause is the time between two attempts.
	retryPause = 100 * time.Millisecond
	// maxKeyLength keeps a key's subject below the 4096 bytes of NATS's protocol line.
	// A server closes the connection of a client that sends a longer one.
	maxKeyLength = 2048
)

// openBucket creates the bucket unless it exists, and waits for its servers until ctx ends.
func openBucket(ctx context.Context, conn *nats.Conn, name string, ttl time.Duration) (*bucket, error) {
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err //nolint:wrapcheck // NewRegistryStore names the operation
	}
	for attempt := 1; ; attempt++ {
		kv, stream, err := tryOpenBucket(ctx, js, name, ttl)
		if err == nil {
			return &bucket{KeyValue: kv, stream: stream, conn: conn}, nil
		}
		if !isTransient(err) {
			return nil, err
		}
		if attempt == 1 {
			log.Printf("bennunats: the registry store waits for %d servers with JetStream: %v", copyCount, err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("no %d servers with JetStream: %w (last error: %w)", copyCount, ctx.Err(), err)
		case <-time.After(retryPause):
		}
	}
}

func tryOpenBucket(ctx context.Context, js jetstream.JetStream, name string, ttl time.Duration) (jetstream.KeyValue, jetstream.Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	config := streamConfig(name, ttl)
	if _, err := js.CreateStream(ctx, config); err != nil && !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		return nil, nil, err //nolint:wrapcheck // NewRegistryStore names the operation
	}
	stream, err := js.Stream(ctx, config.Name)
	if err != nil {
		return nil, nil, err //nolint:wrapcheck // NewRegistryStore names the operation
	}
	if currentTTL := stream.CachedInfo().Config.MaxAge; currentTTL != ttl {
		return nil, nil, fmt.Errorf("the bucket %s has a TTL of %v, not %v; every process needs the same TTL", name, currentTTL, ttl)
	}
	kv, err := js.KeyValue(ctx, name)
	return kv, stream, err //nolint:wrapcheck // NewRegistryStore names the operation
}

// keys returns the keys that the stream's leader has, also those that it remembers as removed.
func (b *bucket) keys(ctx context.Context) (map[string]struct{}, error) {
	prefix := subjectPrefix(b.Bucket())
	info, err := b.stream.Info(ctx, jetstream.WithSubjectFilter(prefix+">"))
	if err != nil {
		return nil, err //nolint:wrapcheck // Watch names the operation
	}
	keys := make(map[string]struct{}, len(info.State.Subjects))
	for subject := range info.State.Subjects {
		keys[strings.TrimPrefix(subject, prefix)] = struct{}{}
	}
	return keys, nil
}

// subjectPrefix returns the part of a key's NATS subject before the key.
func subjectPrefix(bucket string) string { return "$KV." + bucket + "." }

// streamConfig returns the configuration of the stream behind a key-value bucket.
func streamConfig(name string, ttl time.Duration) jetstream.StreamConfig {
	config := jetstream.StreamConfig{
		Name:              "KV_" + name,
		Subjects:          []string{subjectPrefix(name) + ">"},
		MaxMsgsPerSubject: 1,
		MaxAge:            ttl,
		Replicas:          copyCount,
		Discard:           jetstream.DiscardNew,
		DenyDelete:        true,
		AllowRollup:       true,
		AllowMsgTTL:       true,
		// The stream's leader answers every read. With direct reads, which jetstream's own
		// CreateKeyValue turns on, a server with an old copy could answer.
		AllowDirect: false,
	}
	if ttl != neverExpires {
		// Without a marker, a watcher does not learn of an expired key.
		config.SubjectDeleteMarkerTTL = markerTTL
	}
	return config
}

// isTransient reports whether a cluster that starts or elects a leader can cause the error.
func isTransient(err error) bool {
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && (apiErr.Code == http.StatusServiceUnavailable || slices.Contains(transientCodes, apiErr.ErrorCode)) {
		return true
	}
	return slices.ContainsFunc(transientErrors, func(transient error) bool { return errors.Is(err, transient) })
}

var (
	transientErrors = []error{
		context.DeadlineExceeded, context.Canceled, nats.ErrTimeout, nats.ErrNoResponders, nats.ErrDisconnected,
		jetstream.ErrStreamNotFound, jetstream.ErrBucketNotFound, // from a server that has not heard of the new bucket
	}
	// transientCodes are, in order: no suitable peers, JetStream not in clustered mode,
	// cluster not assigned to this server, cluster cannot handle the request.
	transientCodes = []jetstream.ErrorCode{10005, 10006, 10007, 10009}
)

// isConflict reports whether a write failed because the key has another revision than the caller expected.
func isConflict(err error) bool {
	// A stream with several copies has a code of its own, which ErrKeyExists does not match.
	var apiErr *jetstream.APIError
	return errors.Is(err, jetstream.ErrKeyExists) ||
		errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant
}

// encodeKey returns the name as a key: "/" becomes "=2F", and so does each byte that a key cannot hold.
func encodeKey(name string) (string, error) {
	if name == "" {
		return "", errors.New("the name is empty")
	}
	var key strings.Builder
	for _, c := range []byte(name) {
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_':
			key.WriteByte(c)
		default:
			fmt.Fprintf(&key, "=%02X", c)
		}
	}
	if key.Len() > maxKeyLength {
		return "", fmt.Errorf("the name takes %d bytes as a NATS key, and %d is the limit", key.Len(), maxKeyLength)
	}
	return key.String(), nil
}

// decodeKey returns the name that encodeKey got.
func decodeKey(key string) (string, error) {
	return url.PathUnescape(strings.ReplaceAll(key, "=", "%")) //nolint:wrapcheck // the error shows the escape
}
