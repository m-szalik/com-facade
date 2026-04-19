package com

import (
	"context"
	"io"
)

type MessageSubscriptionFunct func(sCtx context.Context, topic string, retained bool, data []byte)

type ConnectionErrorHandler func(err error)

type Facade interface {
	io.Closer
	Connect() error
	IsConnected() bool
	Subscribe(topic string, handler MessageSubscriptionFunct) error
	Unsubscribe(topic string) error
	Publish(ctx context.Context, topic string, qos byte, retained bool, payloadObj any) error
}
