package bus

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"example.com/strangler/internal/messageerror"
	"github.com/segmentio/kafka-go"
)

func TestQuarantineDelivery(t *testing.T) {
	bad := []byte("{broken")
	message := kafka.Message{Topic: "notifications", Partition: 2, Offset: 4, Key: []byte("key"), Value: bad, Headers: []kafka.Header{
		{Key: "message-id", Value: []byte("m4")}, {Key: "correlation-id", Value: []byte("c4")}}}
	ctx := context.Background()
	transient := errors.New("timeout")
	permanent := messageerror.Permanent(errors.New("bad JSON"))
	for _, tc := range []struct {
		name       string
		results    []error
		quarantine bool
	}{
		{"valid", []error{nil}, false},
		{"recover", []error{transient, transient, nil}, false},
		{"invalid", []error{permanent}, true},
		{"exhausted", []error{transient, transient, transient}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, publishes := 0, 0
			err := quarantineDelivery(ctx, message, 3, 0, func(_ context.Context, _ kafka.Message, attempt int) error {
				calls++
				if calls != attempt || calls > len(tc.results) {
					t.Fatalf("unexpected attempt %d", attempt)
				}
				return tc.results[calls-1]
			}, func(_ context.Context, topic, key string, body any) error {
				publishes++
				want := QuarantinedDelivery{Topic: "notifications", Partition: 2, Offset: 4, Key: []byte("key"), Payload: bad, MessageID: "m4", CorrelationID: "c4", Attempts: len(tc.results), Error: tc.results[len(tc.results)-1].Error()}
				if topic != "notifications.dlq" || key != "notifications:2:4" || !reflect.DeepEqual(body, want) {
					t.Errorf("unexpected envelope: %+v", body)
				}
				return nil
			})
			if err != nil || calls != len(tc.results) || publishes > 1 || (publishes == 1) != tc.quarantine {
				t.Fatalf("err=%v calls=%d publishes=%d", err, calls, publishes)
			}
		})
	}
	t.Run("failed publication blocks acknowledgement until broker confirms", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		publishes := 0
		err := quarantineDelivery(ctx, message, 3, 0, func(context.Context, kafka.Message, int) error { return permanent }, func(context.Context, string, string, any) error {
			publishes++
			if publishes == 2 {
				cancel()
			}
			return transient
		})
		if !errors.Is(err, context.Canceled) || publishes != 2 {
			t.Fatalf("delivery acknowledged without confirmed DLQ publication: err=%v, publishes=%d", err, publishes)
		}
	})
}
