package rabbitmq

import (
	"context"
	"fmt"

	"sonar-observer/internal/resilience"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

type Client struct {
	url  string
	conn *amqp.Connection
	ch   *amqp.Channel
	log  *zap.Logger
}

func New(url string, log *zap.Logger) (*Client, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to rabbitmq: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("failed to open a channel: %w", err)
	}

	log.Info("✅  Successfully connected to RabbitMQ")
	return &Client{url: url, conn: conn, ch: ch, log: log}, nil
}

// dialChannel opens a fresh connection + channel from the stored URL. Used by
// the self-reconnecting listeners after a mid-flight close: the old conn/channel
// are dead, so a full re-dial is required (amqp091 has no built-in reconnect).
func (c *Client) dialChannel(ctx context.Context) (*amqp.Connection, *amqp.Channel, error) {
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	conn, err := amqp.Dial(c.url)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("failed to open a channel: %w", err)
	}
	return conn, ch, nil
}

// superviseListener runs consume in a goroutine and NEVER lets a mid-flight
// close, a failed re-declare, or a panic kill the listener: on any return it
// re-establishes the whole connection+channel and re-runs consume, forever,
// until ctx is cancelled. The very first pass reuses the boot connection
// (c.ch); every reconnect dials fresh with a 10s backoff.
func (c *Client) superviseListener(ctx context.Context, name string, consume func(ctx context.Context, ch *amqp.Channel) error) {
	go func() {
		defer resilience.Recover(c.log, "rabbitmq-"+name+"-listener")
		first := true
		for {
			if ctx.Err() != nil {
				return
			}

			ch := c.ch
			var conn *amqp.Connection
			if !first {
				var err error
				conn, ch, err = c.dialChannel(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.log.Warn("RabbitMQ reconnect failed — staying up and retrying",
						zap.String("listener", name),
						zap.Duration("retry_in", resilience.Interval), zap.Error(err))
					if !resilience.Sleep(ctx, resilience.Interval) {
						return
					}
					continue
				}
			}
			first = false

			err := consume(ctx, ch)
			if conn != nil {
				conn.Close()
			}
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				c.log.Warn("RabbitMQ listener disconnected — reconnecting",
					zap.String("listener", name),
					zap.Duration("retry_in", resilience.Interval), zap.Error(err))
			} else {
				c.log.Warn("RabbitMQ delivery channel closed mid-flight — reconnecting",
					zap.String("listener", name),
					zap.Duration("retry_in", resilience.Interval))
			}
			if !resilience.Sleep(ctx, resilience.Interval) {
				return
			}
		}
	}()
}

// ListenRPC слушает указанную очередь и вызывает handler.
// Если сообщение содержит ReplyTo, результат handler'а отправляется обратно.
// Self-reconnecting: never dies on a mid-flight channel/connection close.
func (c *Client) ListenRPC(ctx context.Context, queueName string, handler func(msg []byte) []byte) error {
	c.superviseListener(ctx, "rpc", func(ctx context.Context, ch *amqp.Channel) error {
		return c.consumeRPC(ctx, ch, queueName, handler)
	})
	return nil
}

// consumeRPC declares the queue + consumer on ch and blocks reading until the
// delivery channel closes (returns nil → caller re-establishes) or ctx cancels.
func (c *Client) consumeRPC(ctx context.Context, ch *amqp.Channel, queueName string, handler func(msg []byte) []byte) error {
	// 1. Объявляем очередь (чтобы она точно существовала)
	q, err := ch.QueueDeclare(
		queueName,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	// 2. Начинаем слушать
	msgs, err := ch.Consume(
		q.Name,
		"observer_consumer", // consumer tag
		false,               // auto-ack (мы будем делать ack руками для надежности)
		false,               // exclusive
		false,               // no-local
		false,               // no-wait
		nil,                 // args
	)
	if err != nil {
		return fmt.Errorf("failed to register a consumer: %w", err)
	}

	c.log.Info("🎧  RabbitMQ listening for RPC commands", zap.String("queue", queueName))

	for {
		select {
		case <-ctx.Done():
			c.log.Info("Stopping RabbitMQ listener")
			return nil
		case d, ok := <-msgs:
			if !ok {
				return nil // Канал закрыт mid-flight — supervisor переустановит
			}

			// 3. Вызываем бизнес-логику
			responseBody := handler(d.Body)

			// 4. Если NestJS ждет ответ (указал ReplyTo), отправляем его
			if d.ReplyTo != "" && responseBody != nil {
				err := ch.PublishWithContext(ctx,
					"",        // exchange (default)
					d.ReplyTo, // routing key (очередь ответа)
					false,     // mandatory
					false,     // immediate
					amqp.Publishing{
						ContentType:   "application/json",
						CorrelationId: d.CorrelationId, // Обязательно возвращаем тот же ID!
						Body:          responseBody,
					})
				if err != nil {
					c.log.Error("Failed to publish RPC response", zap.Error(err))
				}
			}

			// 5. Подтверждаем, что сообщение обработано
			_ = d.Ack(false)
		}
	}
}

// ListenFanout подписывается на широковещательный обменник (Pub/Sub).
// Каждый инстанс сервиса создает свою временную очередь, чтобы получать все сообщения.
// Self-reconnecting: never dies on a mid-flight channel/connection close.
func (c *Client) ListenFanout(ctx context.Context, exchangeName string, handler func(msg []byte)) error {
	c.superviseListener(ctx, "fanout", func(ctx context.Context, ch *amqp.Channel) error {
		return c.consumeFanout(ctx, ch, exchangeName, handler)
	})
	return nil
}

// consumeFanout declares the exchange + exclusive queue + consumer on ch and
// blocks reading until the delivery channel closes (returns nil → caller
// re-establishes) or ctx cancels.
func (c *Client) consumeFanout(ctx context.Context, ch *amqp.Channel, exchangeName string, handler func(msg []byte)) error {
	// 1. Объявляем Exchange (тип fanout)
	err := ch.ExchangeDeclare(
		exchangeName,
		"fanout",
		false, // durable (в Node.js у нас стоит false)
		false, // auto-deleted
		false, // internal
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare exchange: %w", err)
	}

	// 2. Создаем УНИКАЛЬНУЮ временную очередь для этого конкретного инстанса Go
	q, err := ch.QueueDeclare(
		"",    // пустое имя = RabbitMQ сам сгенерирует случайное (напр. amq.gen-Jz...)
		false, // durable
		false, // delete when unused
		true,  // EXCLUSIVE = очередь умрет, как только микросервис отключится
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare exclusive queue: %w", err)
	}

	// 3. Биндим нашу случайную очередь к обменнику
	err = ch.QueueBind(
		q.Name,
		"", // routing key игнорируется в fanout
		exchangeName,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to bind queue: %w", err)
	}

	// 4. Начинаем слушать
	msgs, err := ch.Consume(
		q.Name,
		"",    // consumer tag
		false, // auto-ack (мы делаем ack вручную)
		true,  // exclusive
		false, // no-local
		false, // no-wait
		nil,   // args
	)
	if err != nil {
		return fmt.Errorf("failed to register a consumer: %w", err)
	}

	c.log.Info("📣  RabbitMQ listening for broadcast events", zap.String("exchange", exchangeName), zap.String("queue", q.Name))

	for {
		select {
		case <-ctx.Done():
			c.log.Info("Stopping RabbitMQ fanout listener")
			return nil
		case d, ok := <-msgs:
			if !ok {
				return nil // Канал закрыт mid-flight — supervisor переустановит
			}
			// Вызываем бизнес-логику (fire-and-forget, нам не нужно отвечать NestJS)
			handler(d.Body)
			_ = d.Ack(false)
		}
	}
}

func (c *Client) Close() {
	if c.ch != nil {
		c.ch.Close()
	}
	if c.conn != nil {
		c.log.Info("🔌  Closing RabbitMQ connection")
		c.conn.Close()
	}
}
