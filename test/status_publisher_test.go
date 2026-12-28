package test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"

	ps "github.com/go-yaaf/yaaf-common-pubsub/gpubsub"
)

type StatusPublisher struct {
	uri      string
	name     string
	topic    string
	duration time.Duration
	interval time.Duration
	error    error
}

// NewStatusPublisher is a factory method
func NewStatusPublisher(uri string) *StatusPublisher {
	return &StatusPublisher{uri: uri, name: "demo", topic: "topic", duration: time.Hour, interval: time.Second}
}

// Name configure message queue (topic) name
func (p *StatusPublisher) Name(name string) *StatusPublisher {
	p.name = name
	return p
}

// Topic configure message topic name
func (p *StatusPublisher) Topic(topic string) *StatusPublisher {
	p.topic = topic
	return p
}

// Duration configure for how long the publisher will run
func (p *StatusPublisher) Duration(duration time.Duration) *StatusPublisher {
	p.duration = duration
	return p
}

// Interval configure the time interval between messages
func (p *StatusPublisher) Interval(interval time.Duration) *StatusPublisher {
	p.interval = interval
	return p
}

// Start the publisher
func (p *StatusPublisher) Start(wg *sync.WaitGroup) {
	if mq, err := ps.NewPubSubMessageBus(p.uri); err != nil {
		p.error = err
		wg.Done()
	} else {
		go p.run(wg, mq)
	}
}

// GetError return error
func (p *StatusPublisher) GetError() error {
	return p.error
}

// Run starts the publisher
func (p *StatusPublisher) run(wg *sync.WaitGroup, mq messaging.IMessageBus) {
	defer mq.Close()
	if wg != nil {
		defer wg.Done()
	}

	counter := 0

	// Run publisher until timeout and push status message every time interval
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	timer := time.NewTimer(p.duration)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			cpu := rand.IntN(100)
			ram := rand.IntN(100)
			counter += 1
			message := newStatusMessage(p.topic, NewStatus1(cpu, ram).(*Status), fmt.Sprintf("%d", counter))
			if err := mq.Publish(context.Background(), message); err != nil {
				logger.Error("error publishing message: %s", err.Error())
			} else {
				logger.Info("message: %s published", message.SessionId())
			}
		case <-timer.C:
			return
		}
	}
}
