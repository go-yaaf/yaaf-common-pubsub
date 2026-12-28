// Package gpubsub provides a Google Cloud Pub/Sub implementation of the
// yaaf-common messaging.IMessageBus interface.
package gpubsub

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/iterator"

	"github.com/go-yaaf/yaaf-common/config"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/messaging"
)

// Compile-time assertions ensuring the adapter types satisfy yaaf-common messaging interfaces.
var (
	_ messaging.IMessageBus      = (*pubSubAdapter)(nil)
	_ messaging.IMessageProducer = (*pubSubProducer)(nil)
	_ messaging.IMessageConsumer = (*pubSubConsumer)(nil)
)

// Configuration keys (read via yaaf-common config with environment-variable fallback) and defaults
// used to harden the adapter. Defaults preserve historical behavior.
const (
	// cfgAutoCreateResources gates on-demand creation of topics/subscriptions.
	// When false, missing resources cause an error instead of being created implicitly.
	cfgAutoCreateResources = "PUBSUB_AUTO_CREATE_RESOURCES"
	// cfgMaxMessageBytes caps the size of an inbound message payload before it is unmarshalled.
	cfgMaxMessageBytes = "PUBSUB_MAX_MESSAGE_BYTES"

	// defaultMaxMessageBytes is Pub/Sub's own per-message limit (10 MiB).
	defaultMaxMessageBytes = 10 * 1024 * 1024
	// pingTimeout bounds a single connectivity probe attempt.
	pingTimeout = 10 * time.Second
)

// resourceNameRegex enforces Google Pub/Sub resource-id rules: 3-255 characters, starting with
// a letter, and containing only letters, digits and the characters . _ ~ % + -. Crucially it
// rejects '/', preventing an attacker-controlled name from reshaping the fully qualified resource
// path (e.g. "../other-project/topics/x").
var resourceNameRegex = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._~%+\-]{2,254}$`)

// projectIDRegex enforces a safe subset of GCP and emulator project identifiers while rejecting
// path separators, ports, whitespace, control characters, and traversal sequences.
var projectIDRegex = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// validateResourceName verifies that a topic or subscription id is safe to interpolate into a
// fully qualified resource name. kind is used only for the error message ("topic"/"subscription").
func validateResourceName(kind, name string) error {
	if !resourceNameRegex.MatchString(name) {
		return fmt.Errorf("invalid %s name %q: must be 3-255 chars, start with a letter, and contain only letters, digits, and . _ ~ %% + -", kind, name)
	}
	if strings.HasPrefix(strings.ToLower(name), "goog") {
		return fmt.Errorf("invalid %s name %q: must not start with \"goog\"", kind, name)
	}
	return nil
}

// validateProjectID verifies that a project id is safe to interpolate into a Pub/Sub resource path.
func validateProjectID(projectID string) error {
	if projectID == "" || strings.Contains(projectID, "..") || !projectIDRegex.MatchString(projectID) {
		return fmt.Errorf("invalid project ID %q: must be 1-128 chars, start with a letter or digit, contain only letters, digits, and . _ -, and not contain \"..\"", projectID)
	}
	return nil
}

// getConfigValue checks yaaf-common's config store first (preserving programmatic overrides via
// config.Get().AddConfigVar) and falls back to os.LookupEnv because BaseConfig.ScanEnvVariables
// only scans keys pre-registered inside yaaf-common.
func getConfigValue(key string) (string, bool) {
	if val := config.Get().GetStringParamValueOrDefault(key, ""); val != "" {
		return val, true
	}
	return os.LookupEnv(key)
}

// autoCreateResources reports whether missing topics/subscriptions may be created on demand.
func autoCreateResources() bool {
	raw, ok := getConfigValue(cfgAutoCreateResources)
	if !ok {
		return true
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return true
	}
	return parsed
}

// maxMessageBytes returns the configured inbound payload cap in bytes (<= 0 disables the check).
func maxMessageBytes() int {
	raw, ok := getConfigValue(cfgMaxMessageBytes)
	if !ok {
		return defaultMaxMessageBytes
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return defaultMaxMessageBytes
	}
	return parsed
}

// normalizeContext returns context.Background() when ctx is nil.
func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// pubSubAdapter is a Google Pub/Sub implementation of the messaging.IMessageBus interface.
// It provides a way to interact with Google Cloud Pub/Sub for messaging operations.
type pubSubAdapter struct {
	client    *pubsub.Client // The Google Cloud Pub/Sub client.
	projectID string         // The Google Cloud project id (parsed from the URI).
	uri       string         // The connection URI for the Pub/Sub service.

	mu      sync.Mutex              // Guards cancels and closed.
	cancels map[string]*subReceiver // Active Subscribe receive loops, keyed by subscription id.
	closed  bool                    // Tracks whether Close has been called.
}

// subReceiver holds the cancel func for a single Subscribe receive loop.
// It is stored by pointer so the owning goroutine can verify (by identity) that it
// is still the current registration before de-registering itself.
type subReceiver struct {
	cancel context.CancelFunc
}

// sanitizeURLError strips the raw URL from *url.Error so credentials embedded in malformed
// URIs cannot leak into logs or error responses.
func sanitizeURLError(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err)
	}
	return err
}

// NewPubSubMessageBus is a factory method that creates a new Pub/Sub messaging.IMessageBus implementation.
// It initializes a new Pub/Sub client and returns a pubSubAdapter instance.
// The URI parameter should be in the format: pubsub://projectId
func NewPubSubMessageBus(URI string) (mq messaging.IMessageBus, err error) {
	parsedURI, err := url.Parse(URI)
	if err != nil {
		return nil, fmt.Errorf("invalid URI: %w", sanitizeURLError(err))
	}
	if parsedURI.User != nil {
		return nil, errors.New("URI must not contain user credentials")
	}

	projectID := parsedURI.Host
	if projectID == "" {
		return nil, errors.New("project ID is missing in URI")
	}
	if err := validateProjectID(projectID); err != nil {
		return nil, err
	}

	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("failed to create pubsub client: %w", err)
	}

	return &pubSubAdapter{
		client:    client,
		projectID: projectID,
		uri:       URI,
		cancels:   make(map[string]*subReceiver),
	}, nil
}

// topicPath builds the fully qualified topic name required by the v2 admin API.
// Format: projects/{projectID}/topics/{topicName}
func (r *pubSubAdapter) topicPath(topicName string) string {
	return "projects/" + r.projectID + "/topics/" + topicName
}

// subscriptionPath builds the fully qualified subscription name required by the v2 admin API.
// Format: projects/{projectID}/subscriptions/{subscriptionName}
func (r *pubSubAdapter) subscriptionPath(subscriptionName string) string {
	return "projects/" + r.projectID + "/subscriptions/" + subscriptionName
}

// Ping tests connectivity to the Pub/Sub service by issuing a lightweight ListTopics call
// (page size 1) against the configured project. It retries up to retries times, waiting
// intervalInSeconds between attempts (or stopping early if ctx is cancelled), and returns
// nil on the first success.
func (r *pubSubAdapter) Ping(ctx context.Context, retries uint, intervalInSeconds uint) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.client == nil {
		return errors.New("pubsub client not initialized")
	}
	if retries == 0 {
		retries = 1
	}

	project := "projects/" + r.projectID

	var lastErr error
	for attempt := uint(0); attempt < retries; attempt++ {
		if attempt > 0 && intervalInSeconds > 0 {
			timer := time.NewTimer(time.Duration(intervalInSeconds) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		attemptCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		it := r.client.TopicAdminClient.ListTopics(attemptCtx, &pubsubpb.ListTopicsRequest{Project: project, PageSize: 1})
		_, err := it.Next()
		cancel()

		// An empty project (iterator.Done) still proves the round-trip succeeded.
		if err == nil || errors.Is(err, iterator.Done) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lastErr = err
	}
	return fmt.Errorf("pubsub ping failed after %d attempt(s): %w", retries, lastErr)
}

// Close stops all active subscription receive loops and closes the underlying Pub/Sub client.
// Close is safe to call multiple times; subsequent calls are no-ops.
func (r *pubSubAdapter) Close() error {
	// Cancel every active Subscribe receive loop so no goroutine outlives the client.
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	for _, s := range r.cancels {
		s.cancel()
	}
	clear(r.cancels)
	r.mu.Unlock()

	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

// CloneMessageBus creates and returns a new instance of the pubSubAdapter.
// This allows for creating separate connections or channels for different parts of an application.
func (r *pubSubAdapter) CloneMessageBus() (mq messaging.IMessageBus, err error) {
	return NewPubSubMessageBus(r.uri)
}

// region PRIVATE SECTION ----------------------------------------------------------------------------------------------

// rawToMessage converts a byte slice into a messaging.IMessage.
// It uses the provided MessageFactory to create an instance of the message
// and then unmarshals the byte slice into it.
func rawToMessage(factory messaging.MessageFactory, bytes []byte) (messaging.IMessage, error) {
	if factory == nil {
		return nil, errors.New("message factory cannot be nil")
	}
	// Reject oversized payloads before spending memory/CPU unmarshalling them.
	if max := maxMessageBytes(); max > 0 && len(bytes) > max {
		return nil, fmt.Errorf("message size %d exceeds maximum allowed %d bytes", len(bytes), max)
	}
	message := factory()
	if message == nil {
		return nil, errors.New("message factory returned nil")
	}
	if err := entity.Unmarshal(bytes, &message); err != nil {
		return nil, fmt.Errorf("failed to unmarshal message: %w", err)
	}
	// Guard against JSON "null" payloads which overwrite the interface value with nil.
	if message == nil {
		return nil, errors.New("unmarshaled message is nil")
	}
	return message, nil
}

// messageToRaw converts a messaging.IMessage into a JSON byte slice.
func messageToRaw(message messaging.IMessage) ([]byte, error) {
	if message == nil {
		return nil, errors.New("message cannot be nil")
	}
	bytes, err := entity.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal message: %w", err)
	}
	return bytes, nil
}

// endregion
