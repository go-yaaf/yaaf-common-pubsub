package gpubsub

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/go-yaaf/yaaf-common/config"
	"github.com/go-yaaf/yaaf-common/messaging"
)

type testPayload struct {
	Value string `json:"value"`
}

type testMessage struct {
	messaging.BaseMessage
	Data testPayload `json:"data"`
}

func (m *testMessage) Payload() any { return m.Data }

func newTestMessageFactory() messaging.IMessage {
	return &testMessage{}
}

func makeTestMessage(topic, addressee, value string) messaging.IMessage {
	return &testMessage{
		BaseMessage: messaging.BaseMessage{
			MsgTopic:     topic,
			MsgAddressee: addressee,
			MsgSessionId: "sess-" + value,
		},
		Data: testPayload{Value: value},
	}
}

func setConfigVar(t *testing.T, key, value string) {
	t.Helper()
	prev := config.Get().GetStringParamValueOrDefault(key, "")
	config.Get().AddConfigVar(key, value)
	t.Cleanup(func() {
		config.Get().AddConfigVar(key, prev)
	})
}

func newTestServerAndBus(t *testing.T, projectID string) (*pstest.Server, *pubSubAdapter) {
	t.Helper()
	srv := pstest.NewServer()
	t.Cleanup(func() { _ = srv.Close() })

	// Serve pstest's GServer over an in-memory bufconn listener so tests require no TCP sockets.
	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(grpcSrv, &srv.GServer)
	pubsubpb.RegisterSubscriberServer(grpcSrv, &srv.GServer)
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	client, err := pubsub.NewClient(context.Background(), projectID, option.WithGRPCConn(conn))
	require.NoError(t, err)

	adapter := &pubSubAdapter{
		client:    client,
		projectID: projectID,
		uri:       "pubsub://" + projectID,
		cancels:   make(map[string]*subReceiver),
	}
	t.Cleanup(func() { _ = adapter.Close() })
	return srv, adapter
}

func TestConfigHelpers(t *testing.T) {
	setConfigVar(t, cfgAutoCreateResources, "")
	setConfigVar(t, cfgMaxMessageBytes, "")

	// Defaults when unset.
	t.Setenv(cfgAutoCreateResources, "")
	t.Setenv(cfgMaxMessageBytes, "")
	// Empty env var parses as invalid -> falls back to defaults.
	assert.True(t, autoCreateResources())
	assert.Equal(t, defaultMaxMessageBytes, maxMessageBytes())

	// Environment variables are honored directly.
	t.Setenv(cfgAutoCreateResources, "false")
	t.Setenv(cfgMaxMessageBytes, "256")
	assert.False(t, autoCreateResources())
	assert.Equal(t, 256, maxMessageBytes())

	// Programmatic config.Get().AddConfigVar overrides env vars.
	setConfigVar(t, cfgAutoCreateResources, "true")
	setConfigVar(t, cfgMaxMessageBytes, "0")
	assert.True(t, autoCreateResources())
	assert.Equal(t, 0, maxMessageBytes())
}

func TestNewPubSubMessageBus_URIValidation(t *testing.T) {
	_, err := NewPubSubMessageBus("://bad-uri")
	require.Error(t, err)

	secret := "super-secret-password"
	_, err = NewPubSubMessageBus("pubsub://user:" + secret + "@my-project")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = NewPubSubMessageBus("pubsub://user:" + secret + "@[::1")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	_, err = NewPubSubMessageBus("pubsub://")
	require.Error(t, err)

	_, err = NewPubSubMessageBus("pubsub://proj..ect")
	require.Error(t, err)

	_, err = NewPubSubMessageBus("pubsub://proj:8080")
	require.Error(t, err)
}

func TestStreamingFactory(t *testing.T) {
	secret := "top-secret-token"
	_, err := StreamingFactory("http://user:" + secret + "@[::1")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)

	// Non-pubsub scheme falls back to in-memory bus.
	bus, err := StreamingFactory("memory://local")
	require.NoError(t, err)
	require.NotNil(t, bus)
	assert.NoError(t, bus.Close())

	// Invalid pubsub URI propagates error.
	_, err = StreamingFactory("pubsub://")
	require.Error(t, err)
}

func TestSerializationHelpers(t *testing.T) {
	setConfigVar(t, cfgMaxMessageBytes, "")
	t.Setenv(cfgMaxMessageBytes, "1024")

	// Round-trip.
	orig := makeTestMessage("events-topic", "addr-1", "hello")
	raw, err := messageToRaw(orig)
	require.NoError(t, err)

	decoded, err := rawToMessage(newTestMessageFactory, raw)
	require.NoError(t, err)
	tm, ok := decoded.(*testMessage)
	require.True(t, ok)
	assert.Equal(t, "events-topic", tm.Topic())
	assert.Equal(t, "addr-1", tm.Addressee())
	assert.Equal(t, "hello", tm.Data.Value)

	// Nil message marshal guard.
	_, err = messageToRaw(nil)
	require.Error(t, err)

	// Nil factory guard.
	_, err = rawToMessage(nil, raw)
	require.Error(t, err)

	// Factory returning nil guard.
	_, err = rawToMessage(func() messaging.IMessage { return nil }, raw)
	require.Error(t, err)

	// JSON null payload guard.
	_, err = rawToMessage(newTestMessageFactory, []byte("null"))
	require.Error(t, err)

	// Invalid JSON preserves underlying *json.SyntaxError via %w.
	_, err = rawToMessage(newTestMessageFactory, []byte("{invalid"))
	require.Error(t, err)
	var syntaxErr *json.SyntaxError
	assert.True(t, errors.As(err, &syntaxErr))

	// Oversized payload is rejected.
	t.Setenv(cfgMaxMessageBytes, "8")
	_, err = rawToMessage(newTestMessageFactory, raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds maximum")

	// Non-positive limit disables cap.
	t.Setenv(cfgMaxMessageBytes, "0")
	_, err = rawToMessage(newTestMessageFactory, raw)
	require.NoError(t, err)
}

func TestGuardsWithoutClient(t *testing.T) {
	adapter := &pubSubAdapter{
		projectID: "test-project",
		cancels:   make(map[string]*subReceiver),
	}
	ctx := context.Background()

	assert.Error(t, adapter.Ping(ctx, 1, 0))
	assert.Error(t, adapter.Publish(ctx, makeTestMessage("topic-a", "", "v")))
	_, err := adapter.Subscribe(ctx, "sub-one", newTestMessageFactory, func(messaging.IMessage) bool { return true }, "topic-a")
	assert.Error(t, err)
	assert.False(t, adapter.Unsubscribe(ctx, "sub-one"))
	assert.Error(t, adapter.Push(ctx))
	_, err = adapter.Pop(ctx, newTestMessageFactory, time.Second)
	assert.Error(t, err)
	_, err = adapter.CreateProducer(ctx, "topic-a")
	assert.Error(t, err)
	_, err = adapter.CreateConsumer(ctx, "sub-one", newTestMessageFactory, "topic-a")
	assert.Error(t, err)

	// Idempotent Close on nil client.
	assert.NoError(t, adapter.Close())
	assert.NoError(t, adapter.Close())

	// Nil producer/consumer guards.
	p := &pubSubProducer{topicName: "topic-a"}
	assert.NoError(t, p.Publish(ctx))
	assert.Error(t, p.Publish(ctx, makeTestMessage("topic-a", "", "v")))
	assert.NoError(t, p.Close())

	c := &pubSubConsumer{topicName: "topic-a"}
	_, err = c.Read(ctx, time.Second)
	assert.Error(t, err)
	assert.NoError(t, c.Close())
}

func TestPubSubAdapter_PingAndCancel(t *testing.T) {
	_, bus := newTestServerAndBus(t, "ping-project")

	require.NoError(t, bus.Ping(context.Background(), 2, 0))

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err := bus.Ping(cancelledCtx, 2, 1)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestPubSubAdapter_PublishSubscribeLifecycle(t *testing.T) {
	setConfigVar(t, cfgAutoCreateResources, "true")
	setConfigVar(t, cfgMaxMessageBytes, "1024")
	setConfigVar(t, config.CfgEnableMessageOrdering, "false")

	srv, bus := newTestServerAndBus(t, "pubsub-lifecycle")
	ctx := context.Background()

	// Publish across multiple topics (including nil element skipped) to verify multi-topic batching.
	err := bus.Publish(ctx,
		nil,
		makeTestMessage("topic-alpha", "", "pre-sub"),
		makeTestMessage("topic-beta", "", "beta-1"),
	)
	require.NoError(t, err)
	assert.Len(t, srv.Messages(), 2)

	// Subscribe validation guards.
	_, err = bus.Subscribe(ctx, "sub-bad", nil, func(messaging.IMessage) bool { return true }, "topic-alpha")
	require.Error(t, err)
	_, err = bus.Subscribe(ctx, "sub-bad", newTestMessageFactory, nil, "topic-alpha")
	require.Error(t, err)
	_, err = bus.Subscribe(ctx, "sub-bad", newTestMessageFactory, func(messaging.IMessage) bool { return true }, "t1", "t2")
	require.Error(t, err)

	// Subscribe, test NACK redelivery once, then ACK.
	received := make(chan string, 10)
	var nackedOnce atomic.Bool
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()

	subID, err := bus.Subscribe(subCtx, "sub-alpha", newTestMessageFactory, func(msg messaging.IMessage) bool {
		tm := msg.(*testMessage)
		if tm.Data.Value == "nack-me" && nackedOnce.CompareAndSwap(false, true) {
			return false
		}
		received <- tm.Data.Value
		return true
	}, "topic-alpha")
	require.NoError(t, err)
	assert.Equal(t, "sub-alpha", subID)

	// Publish valid messages (after subscription exists), NACK'd message, malformed JSON, JSON null, and oversized message.
	require.NoError(t, bus.Publish(ctx,
		makeTestMessage("topic-alpha", "", "m1"),
		makeTestMessage("topic-alpha", "", "m2"),
		makeTestMessage("topic-alpha", "", "nack-me"),
	))
	topicFQN := bus.topicPath("topic-alpha")
	srv.Publish(topicFQN, []byte("{not-json"), nil)
	srv.Publish(topicFQN, []byte("null"), nil)
	srv.Publish(topicFQN, []byte(`{"topic":"topic-alpha","data":{"value":"`+strings.Repeat("x", 2048)+`"}}`), nil)

	got := make(map[string]bool)
	deadline := time.After(5 * time.Second)
	for len(got) < 3 {
		select {
		case v := <-received:
			got[v] = true
		case <-deadline:
			t.Fatalf("timed out waiting for messages, got: %v", got)
		}
	}
	assert.True(t, got["m1"])
	assert.True(t, got["m2"])
	assert.True(t, got["nack-me"])
	assert.True(t, nackedOnce.Load())

	// Cancelling subCtx stops the loop and deregisters it.
	subCancel()
	require.Eventually(t, func() bool {
		bus.mu.Lock()
		defer bus.mu.Unlock()
		return len(bus.cancels) == 0
	}, 3*time.Second, 20*time.Millisecond)

	// Unsubscribe rejects invalid name and removes valid subscription.
	assert.False(t, bus.Unsubscribe(ctx, "../bad"))
	assert.True(t, bus.Unsubscribe(ctx, "sub-alpha"))

	// Close is idempotent and prevents new subscriptions.
	require.NoError(t, bus.Close())
	require.NoError(t, bus.Close())
	_, err = bus.Subscribe(ctx, "sub-after-close", newTestMessageFactory, func(messaging.IMessage) bool { return true }, "topic-alpha")
	require.Error(t, err)
}

func TestPubSubAdapter_ProducerAndConsumer(t *testing.T) {
	setConfigVar(t, cfgAutoCreateResources, "true")
	setConfigVar(t, config.CfgEnableMessageOrdering, "true")

	srv, bus := newTestServerAndBus(t, "prod-cons-project")
	ctx := context.Background()

	// CreateConsumer validation guards.
	_, err := bus.CreateConsumer(ctx, "orders-sub", nil, "orders-topic")
	require.Error(t, err)
	_, err = bus.CreateConsumer(ctx, "orders-sub", newTestMessageFactory, "t1", "t2")
	require.Error(t, err)

	// Create consumer BEFORE publishing so the subscription receives subsequent messages.
	consumer, err := bus.CreateConsumer(ctx, "orders-sub", newTestMessageFactory, "orders-topic")
	require.NoError(t, err)
	defer consumer.Close()

	producer, err := bus.CreateProducer(ctx, "orders-topic")
	require.NoError(t, err)
	defer producer.Close()

	// Single publish + topic filtering + ordering key.
	require.NoError(t, producer.Publish(ctx, makeTestMessage("orders-topic", "user-1", "o1")))
	require.NoError(t, producer.Publish(ctx, makeTestMessage("other-topic", "user-1", "ignored")))

	// Multi-message batch publish with nil and mismatched topic entries skipped.
	require.NoError(t, producer.Publish(ctx,
		nil,
		makeTestMessage("orders-topic", "user-1", "o2"),
		makeTestMessage("other-topic", "user-2", "ignored-2"),
		makeTestMessage("orders-topic", "user-2", "o3"),
	))

	msgs := srv.Messages()
	require.Len(t, msgs, 3)
	orderingKeys := make([]string, 0, len(msgs))
	for _, m := range msgs {
		orderingKeys = append(orderingKeys, m.OrderingKey)
	}
	assert.ElementsMatch(t, []string{"user-1", "user-1", "user-2"}, orderingKeys)

	seen := make(map[string]bool)
	for i := 0; i < 3; i++ {
		msg, err := consumer.Read(ctx, 5*time.Second)
		require.NoError(t, err)
		seen[msg.(*testMessage).Data.Value] = true
	}
	assert.Equal(t, map[string]bool{"o1": true, "o2": true, "o3": true}, seen)

	// Read timeout returns context.DeadlineExceeded.
	_, err = consumer.Read(ctx, 100*time.Millisecond)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// Caller cancellation returns context.Canceled.
	cancelCtx, cancel := context.WithCancel(ctx)
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	_, err = consumer.Read(cancelCtx, 5*time.Second)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestPubSubAdapter_AutoCreateDisabled(t *testing.T) {
	setConfigVar(t, cfgAutoCreateResources, "false")
	_, bus := newTestServerAndBus(t, "no-autocreate")
	ctx := context.Background()

	// Missing topic fails when auto-creation is disabled.
	_, err := bus.CreateProducer(ctx, "missing-topic")
	require.Error(t, err)
	assert.Contains(t, err.Error(), cfgAutoCreateResources)

	// Pre-create topic and verify missing subscription still fails.
	topicPath := bus.topicPath("existing-topic")
	_, err = bus.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicPath})
	require.NoError(t, err)

	_, err = bus.CreateConsumer(ctx, "missing-sub", newTestMessageFactory, "existing-topic")
	require.Error(t, err)
	assert.Contains(t, err.Error(), cfgAutoCreateResources)

	// Pre-create subscription and verify consumer succeeds.
	subPath := bus.subscriptionPath("existing-sub")
	_, err = bus.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  subPath,
		Topic: topicPath,
	})
	require.NoError(t, err)

	consumer, err := bus.CreateConsumer(ctx, "existing-sub", newTestMessageFactory, "existing-topic")
	require.NoError(t, err)
	assert.NoError(t, consumer.Close())
}

func TestPubSubAdapter_ConcurrentGetOrCreate(t *testing.T) {
	setConfigVar(t, cfgAutoCreateResources, "true")
	_, bus := newTestServerAndBus(t, "concurrent-create")
	ctx := context.Background()

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			topicPath, err := bus.getOrCreateTopic(ctx, "shared-topic")
			if err != nil {
				errs <- err
				return
			}
			if _, err := bus.getOrCreateSubscription(ctx, topicPath, "shared-sub"); err != nil {
				errs <- err
			}
		}()
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent getOrCreate failed: %v", err)
	}
}
