# kariz-sdk-go

The official KARIZ Queue client for Go. Publish messages, run workers, manage queues, and inspect or redrive dead letters.

- **Go:** 1.26 or newer
- **Transport:** gRPC with TLS; local endpoints use insecure gRPC
- **Delivery:** at least once, with retries and dead-letter support

## Install

```sh
go get github.com/karizlabs/kariz-sdk-go
```

## Quick start

Create a queue in KARIZ or with `queue.Create(ctx)` (requires the `queue:create` scope), then publish and consume:

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/karizlabs/kariz-sdk-go"
)

func main() {
	client, err := kariz.New(kariz.Options{APIKey: "YOUR_KARIZ_API_KEY"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	queue, err := client.Queue("welcome-emails")
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	if _, err := queue.Send(ctx, map[string]string{
		"to":       "user@example.com",
		"template": "welcome",
	}, nil); err != nil {
		log.Fatal(err)
	}

	worker, err := queue.StartConsume(ctx, func(ctx context.Context, message *kariz.Message) error {
		return sendEmail(message.Data)
	}, &kariz.ConsumeOptions{Prefetch: 10})
	if err != nil {
		log.Fatal(err)
	}

	// Keep running until Ctrl+C, then shut down.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	select {
	case <-stop:
	case <-worker.Done():
	}
	_ = worker.Close(0)
}
```

Replace the placeholder with your API key; never commit a real key to source control. `sendEmail` represents your application code. The queue must exist before publishing or consuming.

## Coming from Node.js

| Node.js | Go |
| --- | --- |
| `new Kariz({ apiKey })` | `kariz.New(kariz.Options{APIKey: key})` |
| `kariz.queue(name)` | `client.Queue(name)` (also returns an error) |
| `queue.send(data, options)` | `queue.Send(ctx, data, &options)` |
| `queue.consume(handler)` | `queue.StartConsume(ctx, handler, nil)` |
| no equivalent | `queue.Consume(ctx, handler, nil)` (blocks) |
| `autoAck: false` | `ManualAck: true` |
| `throw new NonRetryableError(...)` | `return kariz.NonRetryable(err)` |
| `for await` over `queues()` / `deadLetters()` | returns a slice |

Other methods have the same names, starting with a capital letter.

## Authentication

Create an API key and configure its permissions in the KARIZ platform, then pass that key to `kariz.New`. The SDK does not create API keys or configure permissions. Assign the scopes your application needs:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

## Publishing messages

`Send` accepts JSON values, strings, or `[]byte`:

```go
result, err := queue.Send(ctx, map[string]any{"orderId": "order-42"}, &kariz.SendOptions{
	MessageID:   "order-42",           // Stable ID makes application-level retries idempotent
	GroupID:     "customer-7",         // Messages in a group are delivered one at a time, in order
	Delay:       60 * time.Second,     // Or use ScheduledAt: time.Now().Add(...)
	MaxAttempts: 5,
	Headers:     map[string]string{"source": "web"},
})
if err != nil {
	return err
}
log.Println(result.MessageID, result.Duplicate)
```

If omitted, `MessageID` is generated automatically. The SDK also retries transient publish failures using the same ID, and reports `Duplicate: true` when the ID was already published with the same content.

## Consuming messages

Returning `nil` from a handler acknowledges the message. Returning an error retries it; after the queue's maximum attempts, it moves to dead letters. Wrap an error with `kariz.NonRetryable` to skip retries:

```go
worker, err := queue.StartConsume(ctx, func(ctx context.Context, message *kariz.Message) error {
	data, _ := message.Data.(map[string]any)
	if data["email"] == nil {
		return kariz.NonRetryable(errors.New("email is required"))
	}
	return sendEmail(message.Data)
}, &kariz.ConsumeOptions{
	Prefetch: 10,
	OnError:  func(err error) { log.Println(err) },
})
```

`queue.Consume(ctx, handler, options)` is the blocking variant: it runs until `ctx` is canceled, then waits for running handlers and returns.

Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.ID` and `message.Attempt` to help identify deliveries. `Message.Decode(&target)` unmarshals the JSON body into a struct.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's configured visibility timeout:

```go
worker, err := queue.StartConsume(ctx, handler, &kariz.ConsumeOptions{
	AutoExtendLease: true,
	LeaseDuration:   60 * time.Second,
})
```

`LeaseDuration` tells the consumer when to schedule renewals; it should match the queue's visibility timeout. Set it to the queue's actual value when that value is not 60 seconds. Without renewal, a long-running handler may still be running when its message is delivered again.

### Manual acknowledgement

Set `ManualAck: true` to settle messages yourself. A successful or failed handler is not automatically acknowledged or rejected:

```go
worker, err := queue.StartConsume(ctx, func(ctx context.Context, message *kariz.Message) error {
	if err := doWork(message.Data); err != nil {
		return message.Nack(ctx, &kariz.NackOptions{NoRetry: true, ErrorCode: "bad_input"})
	}
	return message.Ack(ctx)
}, &kariz.ConsumeOptions{ManualAck: true})
```

Use `message.ExtendLease(ctx)` to extend a message's lease once. To renew it automatically until settlement, also set `AutoExtendLease: true`. An unsettled message uses a `prefetch` slot; if its lease expires, it can be delivered again. `worker.Close` does not wait for messages left open.

The message methods are also available with the default auto-ack behavior. Calling `Ack` twice is harmless. If settlement is performed from another process, use the message ID:

```go
_, _ = queue.Ack(ctx, messageID)
_, _ = queue.Nack(ctx, messageID, &kariz.NackOptions{NoRetry: true, ErrorCode: "invalid_message"})
_, _ = queue.ExtendLease(ctx, messageID)
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

### Worker shutdown

`worker.Close(timeout)` waits for running handlers up to `timeout` (or `ConsumeOptions.ShutdownTimeout`, default 30 seconds), then stops the stream. `client.Close()` stops all workers of that client before closing the connection. `worker.Done()` is closed when the worker has stopped.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```go
queue, err := client.Queue("welcome-emails")
if err != nil {
	return err
}

if err := queue.Create(ctx); err != nil { // Fails with already_exists if the queue exists
	return err
}
stats, err := queue.Info(ctx)
_, err = queue.Update(ctx, kariz.UpdateOptions{MaxAttempts: 5, VisibilityTimeout: 120 * time.Second})
err = queue.Pause(ctx)
err = queue.Resume(ctx)
err = queue.Delete(ctx) // Deletion completes in the background

queues, err := client.Queues(ctx, &kariz.ListOptions{PageSize: 50}) // Fetches all pages
```

`MaxAttempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `VisibilityTimeout` (1–43200 seconds) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```go
letters, err := queue.DeadLetters(ctx, &kariz.ListOptions{PageSize: 50}) // Fetches all pages
dead, err := queue.DeadLetter(ctx, "order-42")                           // Includes the decoded body
count, err := queue.Redrive(ctx, kariz.RedriveOptions{MessageIDs: []string{"order-42"}})
// Or: count, err := queue.Redrive(ctx, kariz.RedriveOptions{All: true})
```

## Errors

Failed requests return `*kariz.Error` with a `Code`, such as `permission_denied`, `invalid_argument`, `already_exists`, `payload_too_large`, `unavailable`, or `timeout`. Use `kariz.ErrorCodeOf(err)` to inspect it:

```go
if kariz.ErrorCodeOf(err) == kariz.CodeAlreadyExists {
	// ...
}
```

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [Source code](https://github.com/karizlabs/kariz-sdk-go)
