package gpubsub

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-yaaf/yaaf-common/config"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"
)

// region Message Bus actions ------------------------------------------------------------------------------------------

// Publish sends messages to Google Cloud Pub/Sub topics.
// It ensures that the topic for each message exists, creating it if auto-creation is enabled.
// All messages are marshalled before publishing and dispatched together so the Pub/Sub client
// can batch requests per topic before awaiting publish results.
func (r *pubSubAdapter) Publish(ctx context.Context, messages ...messaging.IMessage) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.client == nil {
		return errors.New("pubsub client not initialized")
	}
	if len(messages) == 0 {
		return nil
	}

	type preparedMsg struct {
		msg  messaging.IMessage
		data []byte
	}
	prepared := make([]preparedMsg, 0, len(messages))
	for _, message := range messages {
		if message == nil {
			continue
		}
		bytes, err := messageToRaw(message)
		if err != nil {
			return fmt.Errorf("failed to serialize message: %w", err)
		}
		prepared = append(prepared, preparedMsg{msg: message, data: bytes})
	}
	if len(prepared) == 0 {
		return nil
	}

	// Register Stop before populating the map so publishers created before an error are still stopped.
	publishersMap := make(map[string]*pubsub.Publisher, 1)
	defer func() {
		for _, publisher := range publishersMap {
			publisher.Stop()
		}
	}()

	for _, pm := range prepared {
		topic := pm.msg.Topic()
		if _, ok := publishersMap[topic]; !ok {
			topicPath, err := r.getOrCreateTopic(ctx, topic)
			if err != nil {
				return fmt.Errorf("failed to get or create topic %q: %w", topic, err)
			}
			publishersMap[topic] = r.newPublisher(topicPath)
		}
	}

	type pendingPublish struct {
		topic  string
		result *pubsub.PublishResult
	}
	pending := make([]pendingPublish, 0, len(prepared))
	for _, pm := range prepared {
		topic := pm.msg.Topic()
		publisher := publishersMap[topic]
		result := publisher.Publish(ctx, buildPubSubMessage(publisher, pm.msg, pm.data))
		pending = append(pending, pendingPublish{topic: topic, result: result})
	}

	for _, p := range pending {
		if _, err := p.result.Get(ctx); err != nil {
			return fmt.Errorf("failed to publish message to topic %q: %w", p.topic, err)
		}
	}
	return nil
}

// Subscribe creates a subscription to a Google Cloud Pub/Sub topic and starts listening for messages.
// This implementation only supports subscribing to a single topic at a time.
// A new subscription is created if one with the given name doesn't already exist and auto-creation is enabled.
// Cancelling ctx, calling Unsubscribe, or calling Close stops the receive loop.
func (r *pubSubAdapter) Subscribe(ctx context.Context, subscriberName string, factory messaging.MessageFactory, callback messaging.SubscriptionCallback, topics ...string) (string, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if r.client == nil {
		return "", errors.New("pubsub client not initialized")
	}
	if len(topics) != 1 {
		return "", errors.New("only one topic is allowed in this implementation")
	}
	if factory == nil {
		return "", errors.New("message factory cannot be nil")
	}
	if callback == nil {
		return "", errors.New("callback cannot be nil")
	}

	topicName, err := r.getOrCreateTopic(ctx, topics[0])
	if err != nil {
		return "", err
	}

	sub, err := r.getOrCreateSubscription(ctx, topicName, subscriberName)
	if err != nil {
		return "", err
	}

	// receiver is the function that will be called for each message.
	receiver := func(msgCtx context.Context, m *pubsub.Message) {
		msg, err := rawToMessage(factory, m.Data)
		if err != nil {
			// Drop the malformed message (Ack to prevent redelivery), but log loudly with the
			// message id so the drop is visible and can be alerted on.
			m.Ack()
			logger.Error("Dropping malformed message id=%s on subscription %s: %v", m.ID, subscriberName, err)
			return
		}
		// Process the message and Acknowledge or Nacknowledge based on the callback result.
		if callback(msg) {
			m.Ack()
		} else {
			m.Nack()
		}
	}

	// Derive a cancellable context from the caller's context so cancellation, Unsubscribe, or Close stops the loop.
	subCtx, cancel := context.WithCancel(ctx)
	subID := sub.ID()
	handle := &subReceiver{cancel: cancel}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancel()
		return "", errors.New("message bus is closed")
	}
	// Cancel any pre-existing loop registered under the same id to avoid leaking it.
	if prev, ok := r.cancels[subID]; ok {
		prev.cancel()
	}
	r.cancels[subID] = handle
	r.mu.Unlock()

	topic := topics[0]
	// Start receiving messages in a background goroutine.
	go func() {
		defer func() {
			// De-register this loop (only if it is still the current registration).
			r.mu.Lock()
			if r.cancels[subID] == handle {
				delete(r.cancels, subID)
			}
			r.mu.Unlock()
			cancel()
		}()

		logger.Info("Starting subscription %s for topic %s", subID, topic)
		if err := sub.Receive(subCtx, receiver); err != nil && subCtx.Err() == nil {
			logger.Error("Subscription %s receive error: %v", subID, err)
		}
		logger.Warn("Subscription %s has ended", subID)
	}()

	return subID, nil
}

// Unsubscribe stops the local receive loop and deletes the subscription from Google Cloud Pub/Sub.
func (r *pubSubAdapter) Unsubscribe(ctx context.Context, subscriptionID string) bool {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		logger.Error("Failed to unsubscribe %s: %v", subscriptionID, err)
		return false
	}
	if r.client == nil {
		logger.Error("Failed to unsubscribe %s: pubsub client not initialized", subscriptionID)
		return false
	}
	if err := validateResourceName("subscription", subscriptionID); err != nil {
		logger.Error("Failed to unsubscribe: %v", err)
		return false
	}

	// Stop the receive goroutine first so it does not keep pulling from a subscription
	// that is about to be deleted.
	r.mu.Lock()
	if handle, ok := r.cancels[subscriptionID]; ok {
		handle.cancel()
		delete(r.cancels, subscriptionID)
	}
	r.mu.Unlock()

	err := r.client.SubscriptionAdminClient.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{
		Subscription: r.subscriptionPath(subscriptionID),
	})
	if err != nil {
		logger.Error("Failed to unsubscribe %s: %v", subscriptionID, err)
		return false
	}
	return true
}

// Push is not supported in the Google Pub/Sub implementation. Use Publish instead.
func (r *pubSubAdapter) Push(ctx context.Context, messages ...messaging.IMessage) error {
	return errors.New("push is not supported in Google pubsub implementation, use Producer.Publish()")
}

// Pop is not supported in the Google Pub/Sub implementation. Use a Consumer to read messages.
func (r *pubSubAdapter) Pop(ctx context.Context, factory messaging.MessageFactory, timeout time.Duration, queue ...string) (messaging.IMessage, error) {
	return nil, errors.New("pop is not supported in Google pubsub implementation, use Consumer.Read()")
}

// CreateProducer creates a message producer for a specific topic.
func (r *pubSubAdapter) CreateProducer(ctx context.Context, topicName string) (messaging.IMessageProducer, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.client == nil {
		return nil, errors.New("pubsub client not initialized")
	}

	topicPath, err := r.getOrCreateTopic(ctx, topicName)
	if err != nil {
		return nil, err
	}
	return &pubSubProducer{topicName: topicName, publisher: r.newPublisher(topicPath)}, nil
}

// CreateConsumer creates a message consumer for a specific topic.
// This implementation only supports consuming from a single topic.
func (r *pubSubAdapter) CreateConsumer(ctx context.Context, subscriberName string, mf messaging.MessageFactory, topics ...string) (messaging.IMessageConsumer, error) {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.client == nil {
		return nil, errors.New("pubsub client not initialized")
	}
	if len(topics) != 1 {
		return nil, errors.New("only one topic is allowed in this implementation")
	}
	if mf == nil {
		return nil, errors.New("message factory cannot be nil")
	}

	topicName, err := r.getOrCreateTopic(ctx, topics[0])
	if err != nil {
		return nil, err
	}

	sub, err := r.getOrCreateSubscription(ctx, topicName, subscriberName)
	if err != nil {
		return nil, err
	}

	return &pubSubConsumer{topicName: topics[0], subscriber: sub, factory: mf}, nil
}

// endregion

// region Producer actions ---------------------------------------------------------------------------------------------

// pubSubProducer is an implementation of messaging.IMessageProducer for Google Cloud Pub/Sub.
type pubSubProducer struct {
	topicName string
	publisher *pubsub.Publisher
}

// Close stops the underlying publisher, flushing any buffered messages and releasing its resources.
func (p *pubSubProducer) Close() error {
	if p.publisher != nil {
		p.publisher.Stop()
	}
	return nil
}

// Publish sends messages to the producer's topic.
// It only publishes non-nil messages that match the producer's topic name.
// If message ordering is enabled, it uses the message's addressee as the ordering key.
// When multiple messages are passed, they are enqueued together so the client can batch them.
func (p *pubSubProducer) Publish(ctx context.Context, messages ...messaging.IMessage) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(messages) == 0 {
		return nil
	}
	if p.publisher == nil {
		return fmt.Errorf("topic %q not initialized", p.topicName)
	}

	// Fast path for a single message avoids allocating intermediate slices.
	if len(messages) == 1 {
		message := messages[0]
		if message == nil || message.Topic() != p.topicName {
			return nil
		}
		bytes, err := messageToRaw(message)
		if err != nil {
			return err
		}
		result := p.publisher.Publish(ctx, buildPubSubMessage(p.publisher, message, bytes))
		if _, err := result.Get(ctx); err != nil {
			return fmt.Errorf("failed to publish message to topic %q: %w", p.topicName, err)
		}
		return nil
	}

	results := make([]*pubsub.PublishResult, 0, len(messages))
	type preparedMsg struct {
		msg  messaging.IMessage
		data []byte
	}
	prepared := make([]preparedMsg, 0, len(messages))
	for _, message := range messages {
		if message == nil || message.Topic() != p.topicName {
			continue
		}
		bytes, err := messageToRaw(message)
		if err != nil {
			return err
		}
		prepared = append(prepared, preparedMsg{msg: message, data: bytes})
	}
	for _, pm := range prepared {
		results = append(results, p.publisher.Publish(ctx, buildPubSubMessage(p.publisher, pm.msg, pm.data)))
	}
	for _, result := range results {
		if _, err := result.Get(ctx); err != nil {
			return fmt.Errorf("failed to publish message to topic %q: %w", p.topicName, err)
		}
	}
	return nil
}

// endregion

// region Consumer actions ---------------------------------------------------------------------------------------------

// pubSubConsumer is an implementation of messaging.IMessageConsumer for Google Cloud Pub/Sub.
type pubSubConsumer struct {
	topicName  string
	subscriber *pubsub.Subscriber
	factory    messaging.MessageFactory
}

// Close does nothing in this implementation, as the underlying subscription is managed by the adapter.
func (c *pubSubConsumer) Close() error {
	return nil
}

// Read blocks until a new message arrives, ctx is cancelled, or timeout expires.
// Use a timeout of 0 for unlimited blocking (bounded only by ctx).
func (c *pubSubConsumer) Read(ctx context.Context, timeout time.Duration) (messaging.IMessage, error) {
	parentCtx := normalizeContext(ctx)
	if err := parentCtx.Err(); err != nil {
		return nil, err
	}
	if c.subscriber == nil {
		return nil, errors.New("subscriber not initialized")
	}
	if c.factory == nil {
		return nil, errors.New("message factory cannot be nil")
	}

	var (
		readCtx context.Context
		cancel  context.CancelFunc
	)
	if timeout > 0 {
		readCtx, cancel = context.WithTimeout(parentCtx, timeout)
	} else {
		readCtx, cancel = context.WithCancel(parentCtx)
	}
	defer cancel()

	type readResult struct {
		msg messaging.IMessage
		err error
	}
	// Buffered (size 1) so the receive callback hands off the first message without
	// blocking and without sharing locals across the callback goroutine boundary.
	resultCh := make(chan readResult, 1)

	recvErr := c.subscriber.Receive(readCtx, func(msgCtx context.Context, m *pubsub.Message) {
		msg, err := rawToMessage(c.factory, m.Data)
		select {
		case resultCh <- readResult{msg: msg, err: err}:
			// This is the message we will return to the caller.
			m.Ack()
			cancel() // Stop receiving after the first message.
		default:
			// A message was already captured (Receive may prefetch several concurrently);
			// Nack the extras so Pub/Sub redelivers them instead of dropping them.
			m.Nack()
		}
	})

	// A delivered message (or its parse error) always takes precedence over the
	// Receive return value, which is typically context.Canceled once we stop.
	select {
	case res := <-resultCh:
		return res.msg, res.err
	default:
	}

	if recvErr != nil && !errors.Is(recvErr, context.Canceled) {
		return nil, recvErr
	}
	if err := parentCtx.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("read timeout: %w", context.DeadlineExceeded)
}

// endregion

// region PRIVATE SECTION ----------------------------------------------------------------------------------------------

// buildPubSubMessage constructs a Pub/Sub message, attaching the message addressee as OrderingKey
// when message ordering is enabled on the publisher.
func buildPubSubMessage(publisher *pubsub.Publisher, msg messaging.IMessage, data []byte) *pubsub.Message {
	psMsg := &pubsub.Message{Data: data}
	if publisher.EnableMessageOrdering && msg.Addressee() != "" {
		psMsg.OrderingKey = msg.Addressee()
	}
	return psMsg
}

// newPublisher creates a Pub/Sub publisher for the given (fully qualified) topic name,
// enabling message ordering on the client side when configured.
func (r *pubSubAdapter) newPublisher(topicName string) *pubsub.Publisher {
	publisher := r.client.Publisher(topicName)
	if config.Get().EnableMessageOrdering() {
		publisher.EnableMessageOrdering = true
	}
	return publisher
}

// getOrCreateTopic retrieves an existing Pub/Sub topic or creates it if it doesn't exist.
// It returns the fully qualified topic name (projects/{project}/topics/{topic}).
func (r *pubSubAdapter) getOrCreateTopic(ctx context.Context, topicName string) (string, error) {
	if r.client == nil {
		return "", errors.New("pubsub client not initialized")
	}
	if err := validateResourceName("topic", topicName); err != nil {
		return "", err
	}
	topicPath := r.topicPath(topicName)

	// In v2 the Exists() helper is gone; probe with a Get and treat NotFound as "create it".
	_, err := r.client.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{Topic: topicPath})
	if err == nil {
		return topicPath, nil
	}
	if status.Code(err) != codes.NotFound {
		return "", fmt.Errorf("failed to check if topic %q exists: %w", topicName, err)
	}

	// The topic is missing: only create it when implicit creation is enabled.
	if !autoCreateResources() {
		return "", fmt.Errorf("topic %q does not exist and auto-creation is disabled (%s=false)", topicName, cfgAutoCreateResources)
	}

	if _, err = r.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicPath}); err != nil {
		// Handle concurrent creation races gracefully.
		if status.Code(err) == codes.AlreadyExists {
			return topicPath, nil
		}
		return "", fmt.Errorf("failed to create topic %q: %w", topicName, err)
	}
	return topicPath, nil
}

// getOrCreateSubscription retrieves an existing subscription or creates a new one for a given topic.
// The topicName parameter must be the fully qualified topic name.
func (r *pubSubAdapter) getOrCreateSubscription(ctx context.Context, topicName string, subscriberName string) (*pubsub.Subscriber, error) {
	if r.client == nil {
		return nil, errors.New("pubsub client not initialized")
	}
	if err := validateResourceName("subscription", subscriberName); err != nil {
		return nil, err
	}
	cfg := config.Get()
	subscriptionPath := r.subscriptionPath(subscriberName)

	// Probe with a Get; a NotFound status means we need to create the subscription.
	_, err := r.client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{Subscription: subscriptionPath})
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return nil, fmt.Errorf("failed to check if subscription %q exists: %w", subscriberName, err)
		}

		// The subscription is missing: only create it when implicit creation is enabled.
		if !autoCreateResources() {
			return nil, fmt.Errorf("subscription %q does not exist and auto-creation is disabled (%s=false)", subscriberName, cfgAutoCreateResources)
		}

		ackDeadline := cfg.PubSubAckDeadline()
		if ackDeadline < 0 {
			ackDeadline = 0
		} else if ackDeadline > math.MaxInt32 {
			ackDeadline = math.MaxInt32
		}

		_, err = r.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:                  subscriptionPath,
			Topic:                 topicName,
			AckDeadlineSeconds:    int32(ackDeadline),
			EnableMessageOrdering: cfg.EnableMessageOrdering(),
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return nil, fmt.Errorf("failed to create subscription %q: %w", subscriberName, err)
		}
	}

	// Build the subscriber handle and apply receive settings from the application config.
	sub := r.client.Subscriber(subscriptionPath)
	sub.ReceiveSettings.NumGoroutines = cfg.PubSubNumOfGoroutines()
	sub.ReceiveSettings.MaxOutstandingMessages = cfg.PubSubMaxOutstandingMessages()
	sub.ReceiveSettings.MaxOutstandingBytes = cfg.PubSubMaxOutstandingBytes()

	return sub, nil
}

// endregion
