# com-facade

A Go library providing a unified facade for communication protocols, starting with MQTT.

## Features

- Simple and clean interface for MQTT communication.
- Automatic reconnection and subscription resumption.
- Customizable message serialization.
- Flexible configuration via functional options.
- Integration with `slog` and `logrus` for logging.

## Installation

```bash
go get github.com/m-szalik/com-facade
```

## Usage

### MQTT Facade

Here is a basic example of how to use the MQTT facade:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/m-szalik/com-facade/mqtt"
)

func main() {
	ctx := context.Background()
	
	// Create a new MQTT facade
	facade := mqtt.NewFacade(ctx, "my-client-id", 
		mqtt.WithBroker("localhost:1883"),
	)
	
	// Connect to the broker
	if err := facade.Connect(); err != nil {
		panic(err)
	}
	defer facade.Close()

	// Subscribe to a topic
	err := facade.Subscribe("test/topic", func(ctx context.Context, topic string, retained bool, data []byte) {
		fmt.Printf("Received message on %s: %s\n", topic, string(data))
	})
	if err != nil {
		panic(err)
	}

	// Publish a message
	payload := map[string]string{"message": "hello world"}
	err = facade.Publish(ctx, "test/topic", 1, false, payload)
	if err != nil {
		panic(err)
	}

	// Keep running for a bit
	time.Sleep(5 * time.Second)
}
```

## Configuration Options

The `NewFacade` function accepts several options:

- `WithBroker(hostPort string)`: Set the MQTT broker address.
- `WithUsernamePassword(user, password string)`: Set credentials for the broker.
- `WithConnectionErrorHandler(handler com.ConnectionErrorHandler)`: Set a custom connection error handler.
- `WithDefaultMessageSerializer(serializer func(any) ([]byte, error))`: Set a custom message serializer (defaults to JSON).

## License

This project is licensed under the Apache License 2.0. See the [LICENSE](LICENSE) file for details.
