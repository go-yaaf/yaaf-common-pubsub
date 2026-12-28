package main

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"
)

type StatusPublisher struct {
	name     string
	topic    string
	duration time.Duration
	interval time.Duration
	error    error
	mq       messaging.IMessageBus
}

// NewStatusPublisher is a factory method
func NewStatusPublisher(bus messaging.IMessageBus) *StatusPublisher {
	return &StatusPublisher{mq: bus, name: "demo", topic: "status", duration: time.Hour, interval: time.Second}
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
	go p.run(wg)
}

// GetError return error
func (p *StatusPublisher) GetError() error {
	return p.error
}

// Run starts the publisher
func (p *StatusPublisher) run(wg *sync.WaitGroup) {
	if wg != nil {
		defer wg.Done()
	}

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	timer := time.NewTimer(p.duration)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			cpu := rand.IntN(100)
			ram := rand.IntN(100)
			message := newStatusMessage(p.topic, NewStatus1(cpu, ram).(*Status))
			if err := p.mq.Publish(context.Background(), message); err != nil {
				logger.Error("error publishing message: %s", err.Error())
			}
		case <-timer.C:
			return
		}
	}
}
