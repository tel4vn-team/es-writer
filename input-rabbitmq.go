package es_writer

import (
	"context"
	"sync"

	"github.com/sirupsen/logrus"
	"github.com/streadway/amqp"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
	"gopkg.in/olivere/elastic.v5"
)

type RabbitMqInput struct {
	ch   *amqp.Channel
	tags []uint64
}

func (this *RabbitMqInput) messages(flags Container) <-chan amqp.Delivery {
	// Declare main queue with dead letter exchange
	queue, err := this.ch.QueueDeclare(
		*flags.QueueName,
		false, // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		amqp.Table{
			"x-dead-letter-exchange": *flags.Exchange + "-dlx",
		},
	)
	if nil != err {
		logrus.Panic(err)
	}

	err = this.ch.QueueBind(queue.Name, *flags.RoutingKey, *flags.Exchange, true, nil)
	if nil != err {
		logrus.Panic(err)
	}

	messages, err := this.ch.Consume(queue.Name, *flags.ConsumerName, false, false, false, true, nil)
	if nil != err {
		logrus.Panic(err)
	}

	return messages
}

func (this *RabbitMqInput) start(ctx context.Context, flags Container, handler PushCallback, bufferMutex *sync.Mutex) error {
	messages := this.messages(flags)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case message := <-messages:
			bufferMutex.Lock()
			this.onMessage(ctx, message, handler)
			bufferMutex.Unlock()
		}
	}
}

func (this *RabbitMqInput) onMessage(ctx context.Context, m amqp.Delivery, handler PushCallback) {
	if m.DeliveryTag == 0 {
		this.ch.Nack(m.DeliveryTag, false, false)
		return
	}

	// distributed tracing
	carrier := HeaderToTextMapCarrier(m.Headers)
	if spanCtx, err := tracer.Extract(carrier); err == nil {
		opts := []ddtrace.StartSpanOption{
			tracer.ServiceName("es-writer"),
			tracer.SpanType("rabbitmq-consumer"),
			tracer.ResourceName("consumer"),
			tracer.Tag("message.routingKey", m.RoutingKey),
			tracer.ChildOf(spanCtx),
		}

		span := tracer.StartSpan("consumer.forwarding", opts...)
		defer span.Finish()
	}

	err, ack, buffer := handler(ctx, m.Body, m.DeliveryTag)
	if err != nil {
		logrus.WithError(err).Errorln("Failed to handle new message: " + string(m.Body))
	}

	if ack {
		this.ch.Ack(m.DeliveryTag, false)
	}

	if buffer {
		this.tags = append(this.tags, m.DeliveryTag)
	}
}

func (this *RabbitMqInput) onFlush(results []BulkItemResult) {
	successCount := 0
	nackRetriableCount := 0
	nackPermanentCount := 0

	for _, result := range results {
		if result.Success {
			// ACK successful writes
			this.ch.Ack(result.DeliveryTag, false)
			successCount++
		} else if result.Retriable {
			// NACK with requeue for retriable errors
			this.ch.Nack(result.DeliveryTag, false, true)
			nackRetriableCount++
			logrus.
				WithField("deliveryTag", result.DeliveryTag).
				WithField("errorType", getErrorType(result.Error)).
				Warnln("retriable error - message requeued")
		} else {
			// NACK without requeue for permanent errors (goes to DLQ)
			this.ch.Nack(result.DeliveryTag, false, false)
			nackPermanentCount++
			logrus.
				WithField("deliveryTag", result.DeliveryTag).
				WithField("errorType", getErrorType(result.Error)).
				WithField("errorReason", getErrorReason(result.Error)).
				Errorln("permanent error - message sent to DLQ")
		}
	}

	logrus.
		WithField("success", successCount).
		WithField("nackRetriable", nackRetriableCount).
		WithField("nackPermanent", nackPermanentCount).
		Infoln("batch acknowledgment completed")

	// Clear tags
	this.tags = nil
}

func getErrorType(err *elastic.ErrorDetails) string {
	if err == nil {
		return ""
	}
	return err.Type
}

func getErrorReason(err *elastic.ErrorDetails) string {
	if err == nil {
		return ""
	}
	return err.Reason
}
