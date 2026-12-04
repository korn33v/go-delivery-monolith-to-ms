package bus

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"example.com/strangler/internal/messageerror"
	"github.com/segmentio/kafka-go"
)

// QuarantinedDelivery preserves the source position and full bytes. JSON encodes
// the payload and key as base64, including malformed or binary payloads.
type QuarantinedDelivery struct {
	Topic         string `json:"source_topic"`
	Partition     int    `json:"source_partition"`
	Offset        int64  `json:"source_offset"`
	Key           []byte `json:"original_key"`
	Payload       []byte `json:"original_payload"`
	MessageID     string `json:"message_id,omitempty"`
	CorrelationID string `json:"correlation_id,omitempty"`
	Attempts      int    `json:"attempts"`
	Error         string `json:"error"`
}

type QuarantineHandler func(context.Context, kafka.Message, int) error
type QuarantinePublisher func(context.Context, string, string, any) error

// ConsumeQuarantine is the seminar's direct-to-Kafka policy. It retains the
// current record while publication is unavailable, even after exhausting processing attempts.
func ConsumeQuarantine(ctx context.Context, brokers []string, topic, group string, attempts int, handle QuarantineHandler, publish QuarantinePublisher) {
	consumeOrdered(ctx, brokers, topic, group, func(message kafka.Message) bool {
		return quarantineDelivery(ctx, message, max(1, attempts), 200*time.Millisecond, handle, publish) == nil
	})
}

func quarantineDelivery(ctx context.Context, message kafka.Message, limit int, delay time.Duration, handle QuarantineHandler, publish QuarantinePublisher) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := handle(ctx, message, attempt)
		if err == nil {
			slog.Info("seminar message processed", "key", string(message.Key), "offset", message.Offset, "attempt", attempt)
			return nil
		}
		slog.Warn("seminar message failed", "key", string(message.Key), "offset", message.Offset, "attempt", attempt, "error", err)
		if attempt < limit && !messageerror.IsPermanent(err) {
			if !pauseFor(ctx, delay) {
				return ctx.Err()
			}
			continue
		}
		headers := Headers(message.Headers)
		letter := QuarantinedDelivery{
			Topic: message.Topic, Partition: message.Partition, Offset: message.Offset, Key: message.Key, Payload: message.Value,
			MessageID: headers.Get("message-id"), CorrelationID: headers.Get("correlation-id"), Attempts: attempt, Error: err.Error(),
		}
		key := fmt.Sprintf("%s:%d:%d", message.Topic, message.Partition, message.Offset)
		for ctx.Err() == nil {
			write, cancel := context.WithTimeout(ctx, 5*time.Second)
			publishErr := publish(write, message.Topic+".dlq", key, letter)
			cancel()
			if publishErr == nil {
				slog.Info("seminar DLQ confirmed", "key", string(message.Key), "source", key)
				return nil
			}
			slog.Error("seminar DLQ unavailable; offset retained", "source", key, "error", publishErr)
			if !pauseFor(ctx, delay) {
				break
			}
		}
		return ctx.Err()
	}
}
