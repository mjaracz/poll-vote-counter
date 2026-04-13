package natsx

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

const streamName = "POLLING"

type Bus struct {
	nc *nats.Conn
	js nats.JetStreamContext
}

func Connect(url string) (*Bus, error) {
	nc, err := nats.Connect(url, nats.Name("twitter-voting"))
	if err != nil {
		return nil, err
	}

	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, err
	}

	return &Bus{nc: nc, js: js}, nil
}

func (b *Bus) EnsureStream() error {
	_, err := b.js.AddStream(&nats.StreamConfig{
		Name:      streamName,
		Subjects:  []string{"poll.>"},
		Storage:   nats.FileStorage,
		Retention: nats.LimitsPolicy,
		MaxAge:    7 * 24 * time.Hour,
	})
	if err == nil || err == nats.ErrStreamNameAlreadyInUse {
		return nil
	}

	if _, infoErr := b.js.StreamInfo(streamName); infoErr == nil {
		return nil
	}

	return err
}

func (b *Bus) Publish(ctx context.Context, subject string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	_, err = b.js.PublishMsg(&nats.Msg{
		Subject: subject,
		Data:    body,
		Header:  nats.Header{"Nats-Msg-Id": []string{fmt.Sprintf("%s-%d", subject, time.Now().UnixNano())}},
	}, nats.Context(ctx))
	return err
}

func SubscribeJSON[T any](ctx context.Context, bus *Bus, subject string, handler func(context.Context, T) error) (*nats.Subscription, error) {
	return bus.js.Subscribe(subject, func(msg *nats.Msg) {
		var payload T
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			_ = msg.Ack()
			return
		}

		msgCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		if err := handler(msgCtx, payload); err != nil {
			_ = msg.Nak()
			return
		}

		_ = msg.Ack()
	}, nats.ManualAck(), nats.AckExplicit(), nats.DeliverAll(), nats.BindStream(streamName))
}

func (b *Bus) Close() {
	if b.nc != nil {
		b.nc.Close()
	}
}
