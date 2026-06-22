package main

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrEmpty = errors.New("empty")
)

type Broker struct {
	topics map[string]*topic

	mu *sync.Mutex
}

func NewBroker() *Broker {
	return &Broker{
		topics: map[string]*topic{},
		mu:     &sync.Mutex{},
	}
}

func (b *Broker) SendMsg(topic, msg string) {
	t := b.getOrCreateTopic(topic)
	t.addMsg(msg)
}

func (b *Broker) ReadMsg(ctx context.Context, topic string) (string, error) {
	t := b.getOrCreateTopic(topic)
	return t.readMsg(ctx)
}

func (b *Broker) getOrCreateTopic(topic string) *topic {
	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.topics[topic]
	if !ok {
		t = newTopic()
		b.topics[topic] = t
	}

	return t
}

type topic struct {
	messages []string
	waiters  []*waiter

	mu *sync.Mutex
}

type waiter struct {
	ch chan string
}

func newWaiter() *waiter {
	return &waiter{
		ch: make(chan string, 1),
	}
}

func newTopic() *topic {
	return &topic{
		messages: make([]string, 0),
		waiters:  make([]*waiter, 0),
		mu:       &sync.Mutex{},
	}
}

func (t *topic) addMsg(msg string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.messages = append(t.messages, msg)
	t.sendIfNeed()
}

func (t *topic) readMsg(ctx context.Context) (string, error) {
	waiter := newWaiter()
	t.addWaiter(waiter)

	select {
	case msg := <-waiter.ch:
		return msg, nil
	case <-ctx.Done():
		t.delWaiter(waiter)
		select {
		case msg := <-waiter.ch:
			return msg, nil
		default:
			return "", ErrEmpty
		}
	}
}

func (t *topic) addWaiter(w *waiter) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.waiters = append(t.waiters, w)
	t.sendIfNeed()
}

func (t *topic) delWaiter(w *waiter) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, v := range t.waiters {
		if w.ch == v.ch {
			t.waiters = append(t.waiters[:i], t.waiters[i+1:]...)
			break
		}
	}
}

func (t *topic) sendIfNeed() {
	if len(t.waiters) == 0 || len(t.messages) == 0 {
		return
	}

	waiter := t.waiters[0]
	t.waiters = t.waiters[1:]

	msg := t.messages[0]
	t.messages = t.messages[1:]

	waiter.ch <- msg
}
