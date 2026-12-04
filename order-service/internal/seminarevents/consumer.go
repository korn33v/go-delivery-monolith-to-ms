// Package seminarevents validates demo notifications on a separate Kafka topic.
package seminarevents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"example.com/strangler/internal/messageerror"
	"github.com/segmentio/kafka-go"
)

const Topic = "seminar.notifications.v1"

func Handle(_ context.Context, message kafka.Message, attempt int) error {
	var notification struct {
		Text              string `json:"text"`
		TemporaryFailures int    `json:"temporary_failures"`
	}
	if err := json.Unmarshal(message.Value, &notification); err != nil {
		return messageerror.Permanent(err)
	}
	if strings.TrimSpace(notification.Text) == "" || notification.TemporaryFailures < 0 {
		return messageerror.Permanent(errors.New("notification requires text and non-negative temporary_failures"))
	}
	if attempt <= notification.TemporaryFailures {
		return errors.New("simulated notification dependency failure")
	}
	return nil
}
