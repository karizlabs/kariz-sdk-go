package kariz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Integration tests run only when KARIZ_TEST_URL and KARIZ_TEST_KEY are set.
func integrationClient(t *testing.T) (*Client, string, string) {
	t.Helper()
	url := envOrSkip(t, "KARIZ_TEST_URL")
	key := envOrSkip(t, "KARIZ_TEST_KEY")
	client, err := New(Options{APIKey: key, URL: url})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, url, key
}

func envOrSkip(t *testing.T, name string) string {
	t.Helper()
	value := testEnv(name)
	if value == "" {
		t.Skipf("set %s and KARIZ_TEST_KEY to run integration tests", name)
	}
	return value
}

func testQueueName(prefix string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}

func assertErrorCode(t *testing.T, err error, code ErrorCode) {
	t.Helper()
	if ErrorCodeOf(err) != code {
		t.Fatalf("got %v, want code %s", err, code)
	}
}

func settled(t *testing.T, ctx context.Context, q *Queue) uint64 {
	t.Helper()
	info, err := q.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return info.Ready + info.InFlight + info.Delayed + info.DeadLettered
}

func TestIntegrationSendConsumeAndDuplicate(t *testing.T) {
	client, _, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q, err := client.Queue(testQueueName("sdk-go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Delete(context.Background()) })

	sent, err := q.Send(ctx, map[string]string{"to": "user@example.com"}, &SendOptions{Headers: map[string]string{"source": "test"}})
	if err != nil || sent.Duplicate {
		t.Fatalf("send: %+v %v", sent, err)
	}
	var mu sync.Mutex
	var seen *Message
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		seen = m
		mu.Unlock()
		return nil
	}, &ConsumeOptions{OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return seen != nil
	})
	mu.Lock()
	got := seen
	mu.Unlock()
	if !reflect.DeepEqual(got.Data, map[string]any{"to": "user@example.com"}) || got.ID != sent.MessageID ||
		got.Attempt != 1 || got.Headers["source"] != "test" {
		t.Fatalf("unexpected delivery: %+v", got)
	}
	_ = worker.Close(2 * time.Second)
	if settled(t, ctx, q) != 0 {
		t.Fatal("message was not settled")
	}

	again, err := q.Send(ctx, map[string]string{"to": "user@example.com"}, &SendOptions{MessageID: sent.MessageID, Headers: map[string]string{"source": "test"}})
	if err != nil || !again.Duplicate {
		t.Fatalf("expected duplicate: %+v %v", again, err)
	}
	_, err = q.Send(ctx, "different", &SendOptions{MessageID: sent.MessageID})
	assertErrorCode(t, err, CodeAlreadyExists)
}

func TestIntegrationRetriesAndDeadLetters(t *testing.T) {
	client, _, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	q, err := client.Queue(testQueueName("sdk-go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Delete(context.Background()) })

	var mu sync.Mutex
	var seen []int
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		seen = append(seen, m.Attempt)
		mu.Unlock()
		if m.Attempt == 1 {
			return errors.New("boom")
		}
		return NonRetryable(errors.New("bad input"))
	}, &ConsumeOptions{OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, map[string]int{"n": 1}, &SendOptions{MessageID: "order-1"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) >= 2
	})
	_ = worker.Close(2 * time.Second)

	letters, err := q.DeadLetters(ctx, &ListOptions{PageSize: 1})
	if err != nil || len(letters) != 1 || letters[0].LastErrorMessage != "bad input" {
		t.Fatalf("dead letters: %+v %v", letters, err)
	}
	dead, err := q.DeadLetter(ctx, "order-1")
	if err != nil || !reflect.DeepEqual(dead.Data, map[string]any{"n": float64(1)}) || dead.LastErrorCode != "NonRetryableError" {
		t.Fatalf("dead letter: %+v %v", dead, err)
	}
	count, err := q.Redrive(ctx, RedriveOptions{All: true})
	if err != nil || count != 1 {
		t.Fatalf("redrive: %d %v", count, err)
	}
	worker, err = q.StartConsume(ctx, func(context.Context, *Message) error { return nil }, &ConsumeOptions{OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool { return settled(t, ctx, q) == 0 })
	_ = worker.Close(2 * time.Second)
}

func TestIntegrationManagementAndSettleByID(t *testing.T) {
	client, _, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q, err := client.Queue(testQueueName("sdk-go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Delete(context.Background()) })

	updated, err := q.Update(ctx, UpdateOptions{MaxAttempts: 5, VisibilityTimeout: 120 * time.Second})
	if err != nil || updated.MaxAttempts != 5 || updated.VisibilityTimeout != 120*time.Second {
		t.Fatalf("update: %+v %v", updated, err)
	}
	if err := q.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "blocked", nil); ErrorCodeOf(err) != CodeFailedPrecondition {
		t.Fatalf("expected failed_precondition, got %v", err)
	}
	if err := q.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	queues, err := client.Queues(ctx, &ListOptions{PageSize: 2})
	if err != nil || len(queues) == 0 {
		t.Fatalf("queues: %+v %v", queues, err)
	}

	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error { return nil }, &ConsumeOptions{ManualAck: true, OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "a", &SendOptions{MessageID: "m-ack"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, func() bool {
		info, err := q.Info(ctx)
		return err == nil && info.InFlight == 1
	})
	lease, err := q.ExtendLease(ctx, "m-ack")
	if err != nil || !lease.Accepted || lease.LeaseUntil.Before(time.Now()) {
		t.Fatalf("extend lease: %+v %v", lease, err)
	}
	state, err := q.Ack(ctx, "m-ack")
	if err != nil || state != Acked {
		t.Fatalf("ack: %q %v", state, err)
	}
	state, err = q.Ack(ctx, "m-ack")
	if err != nil || state != AlreadyAcked {
		t.Fatalf("second ack: %q %v", state, err)
	}
	_ = worker.Close(2 * time.Second)
}

func TestIntegrationLongRunningLease(t *testing.T) {
	client, _, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	q, err := client.Queue(testQueueName("sdk-go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Delete(context.Background()) })
	if _, err := q.Update(ctx, UpdateOptions{VisibilityTimeout: 3 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "slow", nil); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		calls.Add(1)
		select {
		case <-time.After(9 * time.Second):
			return nil
		case <-ctx.Done():
			return nil
		}
	}, &ConsumeOptions{AutoExtendLease: true, LeaseDuration: 3 * time.Second, OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, func() bool { return settled(t, ctx, q) == 0 })
	_ = worker.Close(2 * time.Second)
	if calls.Load() != 1 {
		t.Fatalf("expected 1 handler call, got %d", calls.Load())
	}
}

func TestIntegrationWrongAPIKey(t *testing.T) {
	_, url, _ := integrationClient(t)
	client, err := New(Options{APIKey: "krz_test_wrong", URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	q, err := client.Queue(testQueueName("sdk-go"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err = q.Send(ctx, "x", nil)
	if err == nil || (ErrorCodeOf(err) != CodePermissionDenied && ErrorCodeOf(err) != CodeUnauthenticated) {
		t.Fatalf("expected auth error, got %v", err)
	}
}

func testEnv(name string) string {
	return strings.TrimSpace(os.Getenv(name))
}
