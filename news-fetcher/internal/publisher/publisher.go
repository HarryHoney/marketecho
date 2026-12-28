package publisher

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"news-fetcher/internal/model"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultDLXName = "marketecho.dlx"
	DefaultDLQName = "news_articles_dlq"
)

// EventPublisher defines the port for publishing normalized Article events to the message broker.
type EventPublisher interface {
	Publish(ctx context.Context, article *model.Article) error
	Close() error
}

type RabbitMQConfig struct {
	ConnectionURL string
	QueueName     string
	DLXName       string
	DLQName       string
}

type RabbitMQPublisher struct {
	mu        sync.Mutex
	cfg       RabbitMQConfig
	conn      *amqp.Connection
	ch        *amqp.Channel
	queueName string
}

// NewRabbitMQPublisher connects to RabbitMQ, enables publisher confirms, and declares
// the durable topology (DLX, DLQ, and primary queue).
func NewRabbitMQPublisher(cfg RabbitMQConfig) (*RabbitMQPublisher, error) {
	if cfg.DLXName == "" {
		cfg.DLXName = DefaultDLXName
	}
	if cfg.DLQName == "" {
		cfg.DLQName = DefaultDLQName
	}

	p := &RabbitMQPublisher{cfg: cfg}
	if err := p.connectLocked(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *RabbitMQPublisher) connectLocked() error {
	// Close any stale resources first
	if p.ch != nil {
		_ = p.ch.Close()
		p.ch = nil
	}
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}

	conn, err := amqp.Dial(p.cfg.ConnectionURL)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("failed to open RabbitMQ channel: %w", err)
	}

	// Enable Publisher Confirms so Publish waits until RabbitMQ durably accepts each message
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to enable RabbitMQ publisher confirms: %w", err)
	}

	// 1. Declare Dead-Letter Exchange (DLX)
	if err := ch.ExchangeDeclare(
		p.cfg.DLXName, // name
		"direct",      // type
		true,          // durable
		false,         // auto-deleted
		false,         // internal
		false,         // no-wait
		nil,           // arguments
	); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to declare dead-letter exchange %s: %w", p.cfg.DLXName, err)
	}

	// 2. Declare Dead-Letter Queue (DLQ)
	if _, err := ch.QueueDeclare(
		p.cfg.DLQName, // name
		true,          // durable
		false,         // delete when unused
		false,         // exclusive
		false,         // no-wait
		nil,           // arguments
	); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to declare dead-letter queue %s: %w", p.cfg.DLQName, err)
	}

	// 3. Bind DLQ to DLX
	if err := ch.QueueBind(
		p.cfg.DLQName, // queue name
		p.cfg.DLQName, // routing key
		p.cfg.DLXName, // exchange
		false,         // no-wait
		nil,           // arguments
	); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to bind DLQ %s to DLX %s: %w", p.cfg.DLQName, p.cfg.DLXName, err)
	}

	// 4. Declare Durable Main Articles Queue wired to DLX
	mainQueueArgs := amqp.Table{
		"x-dead-letter-exchange":    p.cfg.DLXName,
		"x-dead-letter-routing-key": p.cfg.DLQName,
	}
	q, err := ch.QueueDeclare(
		p.cfg.QueueName, // name
		true,            // durable
		false,           // delete when unused
		false,           // exclusive
		false,           // no-wait
		mainQueueArgs,   // arguments
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to declare durable queue %s: %w", p.cfg.QueueName, err)
	}

	p.conn = conn
	p.ch = ch
	p.queueName = q.Name
	return nil
}

// PrepareArticleForPublish populates missing TraceId and PublishedAtUnix fields and marshals to Protobuf.
func PrepareArticleForPublish(article *model.Article) ([]byte, error) {
	if article == nil {
		return nil, fmt.Errorf("cannot publish nil article")
	}
	if article.TraceId == "" {
		article.TraceId = GenerateW3CTraceID()
	}
	if article.PublishedAtUnix == 0 {
		article.PublishedAtUnix = time.Now().Unix()
	}
	return proto.Marshal(article)
}

// GenerateW3CTraceID generates a W3C Traceparent-formatted string (00-<32hex>-<16hex>-01).
func GenerateW3CTraceID() string {
	traceBytes := make([]byte, 16)
	spanBytes := make([]byte, 8)
	_, _ = rand.Read(traceBytes)
	_, _ = rand.Read(spanBytes)
	return fmt.Sprintf("00-%s-%s-01", hex.EncodeToString(traceBytes), hex.EncodeToString(spanBytes))
}

func (p *RabbitMQPublisher) publishOnceLocked(ctx context.Context, article *model.Article, payload []byte) error {
	if p.conn == nil || p.conn.IsClosed() || p.ch == nil || p.ch.IsClosed() {
		if err := p.connectLocked(); err != nil {
			return err
		}
	}

	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(
		ctx,
		"",          // default exchange
		p.queueName, // routing key
		false,       // mandatory
		false,       // immediate
		amqp.Publishing{
			ContentType:  "application/protobuf",
			DeliveryMode: amqp.Persistent, // Persistent (2)
			Timestamp:    time.Now(),
			MessageId:    article.GetId(),
			Headers: amqp.Table{
				"traceparent": article.GetTraceId(),
			},
			Body: payload,
		},
	)
	if err != nil {
		return err
	}
	if confirm == nil {
		return fmt.Errorf("broker confirmation handle was nil")
	}

	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("waiting for RabbitMQ publisher confirm failed: %w", err)
	}
	if !acked {
		return fmt.Errorf("RabbitMQ negatively acknowledged (NACK) message %s", article.GetId())
	}
	return nil
}

// Publish marshals the article and publishes it with RabbitMQ publisher confirms.
// If the connection/channel dropped, it automatically reconnects and retries once.
func (p *RabbitMQPublisher) Publish(ctx context.Context, article *model.Article) error {
	payload, err := PrepareArticleForPublish(article)
	if err != nil {
		return fmt.Errorf("failed to marshal article to protobuf: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	err = p.publishOnceLocked(ctx, article, payload)
	if err == nil {
		return nil
	}

	log.Printf("RabbitMQ publish error (%v); attempting automatic reconnect and retry...", err)
	if reconnErr := p.connectLocked(); reconnErr != nil {
		return fmt.Errorf("publish failed (%w) and reconnect failed (%v)", err, reconnErr)
	}
	return p.publishOnceLocked(ctx, article, payload)
}

func (p *RabbitMQPublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	if p.ch != nil {
		if err := p.ch.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		p.ch = nil
	}
	if p.conn != nil {
		if err := p.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		p.conn = nil
	}
	return firstErr
}
