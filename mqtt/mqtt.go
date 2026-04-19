package mqtt

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/m-szalik/com-facade"
	"github.com/sirupsen/logrus"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const timeout = 5 * time.Second

type Facade struct {
	client mqtt.Client
	ctx    context.Context
	opts   *options
}

func (m *Facade) Close() error {
	m.client.Disconnect(1000)
	return nil
}

func (m *Facade) Connect() error {
	if token := m.client.Connect(); token.Wait() && token.Error() != nil {
		return token.Error()
	}
	return nil
}

func (m *Facade) IsConnected() bool {
	return m.client.IsConnected()
}

func (m *Facade) Subscribe(topic string, handler com.MessageSubscriptionFunct) error {
	token := m.client.Subscribe(topic, 1, func(client mqtt.Client, msg mqtt.Message) {
		defer msg.Ack()
		go func(message mqtt.Message) {
			opCtx, cancel := context.WithTimeout(m.ctx, 20*time.Second)
			defer cancel()
			handler(opCtx, message.Topic(), message.Retained(), message.Payload())
		}(msg)
	})

	if !token.WaitTimeout(timeout) {
		return fmt.Errorf("subscription for %s timeout", topic)
	}
	if token.Error() != nil {
		return fmt.Errorf("subscription for %s error - %w", topic, token.Error())
	}
	return nil
}

func (m *Facade) Unsubscribe(topic string) error {
	token := m.client.Unsubscribe(topic)
	if !token.WaitTimeout(timeout) {
		return fmt.Errorf("unsubscribe for %s timeout", topic)
	}
	if token.Error() != nil {
		return fmt.Errorf("unsubscribe for %s error - %w", topic, token.Error())
	}
	return nil
}

func (m *Facade) Publish(ctx context.Context, topic string, qos byte, retained bool, payloadObj any) error {
	var buff []byte
	switch x := payloadObj.(type) {
	case string:
		buff = []byte(x)
	case []byte:
		buff = x
	default:
		tmp, err := m.opts.defaultMessageSerializer(payloadObj)
		if err != nil {
			return err
		}
		buff = tmp
	}
	token := m.client.Publish(topic, qos, retained, buff)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}

	pErr := token.Error()
	if pErr != nil {
		return fmt.Errorf("publication to %s error - %w", topic, pErr)
	}
	return nil
}

type mqttLogger struct {
	lev logrus.Level
}

func (m *mqttLogger) Println(v ...interface{}) {
	logrus.StandardLogger().Log(m.lev, v...)
}

func (m *mqttLogger) Printf(format string, v ...interface{}) {
	logrus.StandardLogger().Log(m.lev, fmt.Sprintf(format, v...))
}

func newMqttLogger(lev logrus.Level) mqtt.Logger {
	return &mqttLogger{
		lev: lev,
	}
}

type options struct {
	connectionErrorHandler   com.ConnectionErrorHandler
	defaultMessageSerializer func(any) ([]byte, error)
	clientOptions            *mqtt.ClientOptions
	hostPort                 string
}

type Option func(*options, *mqtt.ClientOptions)

func WithMQTTOptions(f func(clientOptions *mqtt.ClientOptions)) Option {
	return func(facadeOpts *options, clientOpts *mqtt.ClientOptions) {
		f(clientOpts)
	}
}

func WithHostPort(hostPort string) Option {
	return func(facadeOpts *options, clientOpts *mqtt.ClientOptions) {
		facadeOpts.hostPort = hostPort
		clientOpts.AddBroker(hostPort)
	}
}

func WithConnectionErrorHandler(handler func(err error)) Option {
	return func(facadeOpts *options, _ *mqtt.ClientOptions) {
		facadeOpts.connectionErrorHandler = handler
	}
}

func WithDefaultMessageSerializer(serializer func(any) ([]byte, error)) Option {
	return func(facadeOpts *options, _ *mqtt.ClientOptions) {
		facadeOpts.defaultMessageSerializer = serializer
	}
}

func NewFacade(ctx context.Context, clientID string, optionsToApply ...Option) com.Facade {
	mqtt.DEBUG = mqtt.NOOPLogger{}
	mqtt.WARN = newMqttLogger(logrus.WarnLevel)
	mqtt.ERROR = newMqttLogger(logrus.ErrorLevel)
	mqtt.CRITICAL = newMqttLogger(logrus.ErrorLevel)

	facadeOpts := &options{
		connectionErrorHandler: func(err error) { slog.Error("MQTT: Connection error", "err", err) },
		defaultMessageSerializer: func(a any) ([]byte, error) {
			return json.Marshal(a)
		},
		hostPort: "localhost:1883",
	}

	clientOpts := mqtt.NewClientOptions()
	clientOpts.SetClientID(clientID)
	clientOpts.SetAutoReconnect(true)
	clientOpts.SetResumeSubs(true)
	clientOpts.SetConnectRetry(true)
	clientOpts.SetConnectRetryInterval(3 * time.Second)
	clientOpts.SetOrderMatters(false)
	clientOpts.MaxResumePubInFlight = 0
	clientOpts.MaxReconnectInterval = 10 * time.Second

	for _, opt := range optionsToApply {
		opt(facadeOpts, clientOpts)
	}

	if len(clientOpts.Servers) == 0 {
		clientOpts.AddBroker(facadeOpts.hostPort)
	}

	facade := &Facade{
		client: nil,
		ctx:    ctx,
		opts:   facadeOpts,
	}

	brokers := ""
	for i, server := range clientOpts.Servers {
		if i > 0 {
			brokers += ", "
		}
		brokers += server.String()
	}
	slog.Info("MQTT brokers", "addrs", brokers)

	clientOpts.OnReconnecting = func(client mqtt.Client, options *mqtt.ClientOptions) {
		slog.Default().Info("MQTT: ReConnecting")
	}
	clientOpts.OnConnect = func(client mqtt.Client) {
		slog.Default().Info("MQTT: Connected")
	}
	clientOpts.OnConnectionLost = func(client mqtt.Client, err error) {
		slog.Default().Info("MQTT: Connection lost")
		if facadeOpts.connectionErrorHandler != nil {
			facadeOpts.connectionErrorHandler(err)
		}
	}

	client := mqtt.NewClient(clientOpts)
	facade.client = client
	return facade
}
