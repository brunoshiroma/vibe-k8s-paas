// Package rabbitmq implements the durable job queue used to decouple API
// mutations from the Kubernetes calls performed by the worker.
package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vibe-k8s-paas/backend/internal/domain"
)

const (
	dialTimeout    = 10 * time.Second
	confirmTimeout = 10 * time.Second
)

// Handler consumes one job. Returning an error causes the message to be
// requeued once; execution failures that were already recorded must return nil.
type Handler func(context.Context, domain.Job) error

// Queue is a durable RabbitMQ queue with publisher confirms.
type Queue struct {
	url  string
	name string

	mu   sync.Mutex
	conn *amqp.Connection
	ch   *amqp.Channel
}

// wire is the message representation. Actor and correlation are kept out of the
// payload JSON but travel with the message for tracing.
type wire struct {
	ID            string          `json:"id"`
	ClusterID     string          `json:"clusterId"`
	Type          string          `json:"type"`
	Actor         string          `json:"actor"`
	CorrelationID string          `json:"correlationId"`
	Payload       json.RawMessage `json:"payload"`
}

// Open connects to RabbitMQ and declares the durable job queue.
func Open(url, name string) (*Queue, error) {
	if url == "" {
		return nil, errors.New("RABBITMQ_URL is required")
	}
	if name == "" {
		return nil, errors.New("RABBITMQ_QUEUE is required")
	}
	q := &Queue{url: url, name: name}
	if err := q.connect(); err != nil {
		return nil, err
	}
	return q, nil
}

func (q *Queue) connect() error {
	conn, err := amqp.DialConfig(q.url, amqp.Config{Dial: amqp.DefaultDial(dialTimeout)})
	if err != nil {
		return fmt.Errorf("connect to rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}
	if _, err := ch.QueueDeclare(q.name, true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("declare queue %q: %w", q.name, err)
	}
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}
	q.conn, q.ch = conn, ch
	return nil
}

// ensure reconnects after a lost connection. The caller must hold q.mu.
func (q *Queue) ensure() error {
	if q.conn != nil && !q.conn.IsClosed() && q.ch != nil && !q.ch.IsClosed() {
		return nil
	}
	q.reset()
	return q.connect()
}

func (q *Queue) reset() {
	if q.ch != nil {
		q.ch.Close()
	}
	if q.conn != nil {
		q.conn.Close()
	}
	q.ch, q.conn = nil, nil
}

// Publish writes a persistent job message and waits for the broker confirm.
func (q *Queue) Publish(ctx context.Context, job domain.Job) error {
	body, err := json.Marshal(wire{
		ID: job.ID, ClusterID: job.ClusterID, Type: job.Type,
		Actor: job.Actor, CorrelationID: job.CorrelationID, Payload: job.Payload,
	})
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.ensure(); err != nil {
		return err
	}
	confirmation, err := q.ch.PublishWithDeferredConfirmWithContext(ctx, "", q.name, false, false, amqp.Publishing{
		ContentType:   "application/json",
		DeliveryMode:  amqp.Persistent,
		MessageId:     job.ID,
		CorrelationId: job.CorrelationID,
		Type:          job.Type,
		Timestamp:     time.Now().UTC(),
		Body:          body,
	})
	if err != nil {
		q.reset()
		return fmt.Errorf("publish job: %w", err)
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for publisher confirm: %w", err)
	}
	if !acked {
		return errors.New("rabbitmq rejected the job message")
	}
	return nil
}

// Consume blocks until the context is cancelled or the delivery channel closes.
// Jobs are acknowledged after the handler returns; a handler error requeues the
// message once before it is acknowledged to avoid an infinite poison loop.
func (q *Queue) Consume(ctx context.Context, prefetch int, handler Handler) error {
	q.mu.Lock()
	if err := q.ensure(); err != nil {
		q.mu.Unlock()
		return err
	}
	ch := q.ch
	q.mu.Unlock()
	if prefetch < 1 {
		prefetch = 1
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("set prefetch: %w", err)
	}
	deliveries, err := ch.Consume(q.name, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume queue %q: %w", q.name, err)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("rabbitmq delivery channel closed")
			}
			var message wire
			if err := json.Unmarshal(delivery.Body, &message); err != nil {
				log.Printf("discarding malformed job message: %v", err)
				delivery.Ack(false)
				continue
			}
			job := domain.Job{
				ID: message.ID, ClusterID: message.ClusterID, Type: message.Type,
				Status: domain.JobQueued, Actor: message.Actor,
				CorrelationID: message.CorrelationID, Payload: message.Payload,
			}
			if err := handler(ctx, job); err != nil {
				if !delivery.Redelivered {
					delivery.Nack(false, true)
				} else {
					delivery.Ack(false)
				}
				continue
			}
			delivery.Ack(false)
		}
	}
}

// Close releases the channel and connection.
func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	var err error
	if q.ch != nil {
		err = q.ch.Close()
	}
	if q.conn != nil {
		if closeErr := q.conn.Close(); err == nil {
			err = closeErr
		}
	}
	q.ch, q.conn = nil, nil
	return err
}
