package kariz

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func startFake(t *testing.T) (*fakeServer, *Client) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	fake := newFakeServer()
	pb.RegisterQueueServiceServer(server, fake)
	go func() { _ = server.Serve(listener) }()
	client, err := New(Options{APIKey: "krz_test", URL: "http://" + listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		server.Stop()
		_ = listener.Close()
	})
	return fake, client
}

func makeQueue(t *testing.T, client *Client, suffix string) *Queue {
	t.Helper()
	q, err := client.Queue("test-" + suffix)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(context.Background()); err != nil {
		t.Fatal(err)
	}
	return q
}

func waitFor(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}

func TestParseTarget(t *testing.T) {
	cases := []struct {
		url    string
		target string
		secure bool
	}{
		{"kariz.net:443", "kariz.net:443", true},
		{"kariz.net", "kariz.net:443", true},
		{"localhost:3002", "localhost:3002", false},
		{"localhost", "localhost:80", false},
		{"https://localhost:3002/", "localhost:3002", true},
		{"http://example.com", "example.com:80", false},
		{"[::1]:5000", "[::1]:5000", false},
		{"  https://kariz.net:8443/  ", "kariz.net:8443", true},
	}
	for _, tc := range cases {
		target, secure, err := parseTarget(tc.url)
		if err != nil {
			t.Fatalf("parseTarget(%q): %v", tc.url, err)
		}
		if target != tc.target || secure != tc.secure {
			t.Errorf("parseTarget(%q) = (%q, %v), want (%q, %v)", tc.url, target, secure, tc.target, tc.secure)
		}
	}
	if _, _, err := parseTarget("   "); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid_argument for empty url, got %v", err)
	}
}

func TestNewOptions(t *testing.T) {
	t.Setenv("KARIZ_API_KEY", "")
	t.Setenv("KARIZ_URL", "")
	t.Setenv("KARIZ_QUEUE_URL", "")
	if _, err := New(Options{}); ErrorCodeOf(err) != CodeUnauthenticated {
		t.Fatalf("expected unauthenticated, got %v", err)
	}
	t.Setenv("KARIZ_API_KEY", "krz_env")
	t.Setenv("KARIZ_QUEUE_URL", "localhost:3002")
	client, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if client.key != "krz_env" || client.timeout != 30*time.Second {
		t.Fatalf("unexpected client defaults: %+v", client)
	}
	t.Setenv("KARIZ_URL", "https://localhost:9443")
	client, err = New(Options{URL: "http://127.0.0.1:1", APIKey: "krz_explicit", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if client.key != "krz_explicit" || client.timeout != 5*time.Second {
		t.Fatalf("options did not override env: %+v", client)
	}
	if _, err := New(Options{URL: " "}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid_argument, got %v", err)
	}
	_ = client.Close()
}

func TestCodec(t *testing.T) {
	jsonPayload, jsonType, err := encode(map[string]any{"to": "a@b.c"})
	if err != nil || jsonType != "application/json" {
		t.Fatalf("encode JSON: %q %v", jsonType, err)
	}
	data, err := decode(jsonPayload, jsonType)
	if err != nil || !reflect.DeepEqual(data, map[string]any{"to": "a@b.c"}) {
		t.Fatalf("decode JSON: %v %v", data, err)
	}
	jsonPayload, jsonType, err = encode("hello")
	if err != nil || jsonType != "text/plain; charset=utf-8" {
		t.Fatalf("encode text: %q %v", jsonType, err)
	}
	data, err = decode(jsonPayload, jsonType)
	if err != nil || data != "hello" {
		t.Fatalf("decode text: %v %v", data, err)
	}
	raw := []byte{1, 2, 3}
	jsonPayload, jsonType, err = encode(raw)
	if err != nil || jsonType != "application/octet-stream" {
		t.Fatalf("encode bytes: %q %v", jsonType, err)
	}
	data, err = decode(jsonPayload, jsonType)
	if err != nil || !bytes.Equal(data.([]byte), raw) {
		t.Fatalf("decode bytes: %v %v", data, err)
	}
	if _, _, err := encode(make(chan int)); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid_argument for unsupported data, got %v", err)
	}
	if _, _, err := encode(bytes.Repeat([]byte("a"), MaxPayloadBytes+1)); ErrorCodeOf(err) != CodePayloadTooLarge {
		t.Fatalf("expected payload_too_large, got %v", err)
	}
	if _, err := decode([]byte("not json"), "application/json"); err == nil {
		t.Fatal("expected decode error")
	}
	if data, err := decode([]byte("hi"), "application/problem+json; charset=utf-8"); err == nil {
		t.Fatalf("expected decode error for +json, got %v", data)
	}
}

func TestErrorsAndNonRetryable(t *testing.T) {
	from := status.Error(codes.PermissionDenied, "no scope")
	err := fromGRPC(from)
	if ErrorCodeOf(err) != CodePermissionDenied || !strings.Contains(err.Error(), "no scope") {
		t.Fatalf("unexpected error: %v", err)
	}
	if ErrorCodeOf(fromGRPC(status.Error(codes.Unknown, "oops"))) != CodeUnknown {
		t.Fatal("expected unknown code")
	}
	cause := errors.New("bad input")
	nr := NonRetryable(cause)
	if !IsNonRetryable(nr) || !errors.Is(nr, cause) {
		t.Fatalf("NonRetryable lost cause: %v", nr)
	}
	if IsNonRetryable(cause) {
		t.Fatal("plain error must not be non-retryable")
	}
}

func TestIsRoutineDisconnect(t *testing.T) {
	if !IsRoutineDisconnect(CodeUnavailable, time.Hour) || !IsRoutineDisconnect(CodeUnknown, 20*time.Second) {
		t.Fatal("expected routine disconnect")
	}
	if IsRoutineDisconnect(CodeUnavailable, 500*time.Millisecond) || IsRoutineDisconnect(CodePermissionDenied, time.Hour) {
		t.Fatal("expected non-routine disconnect")
	}
}

func TestValidation(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	if _, err := client.Queue("bad name"); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid queue name, got %v", err)
	}
	q, err := client.Queue("welcome-emails")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "a", &SendOptions{MessageID: strings.Repeat("x", 256)}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid message ID, got %v", err)
	}
	if _, err := q.Send(ctx, "a", &SendOptions{Delay: time.Second, ScheduledAt: time.Now().Add(time.Hour)}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected delay/scheduledAt conflict, got %v", err)
	}
	if _, err := q.Send(ctx, "a", &SendOptions{MaxAttempts: 51}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid MaxAttempts, got %v", err)
	}
	if _, err := q.Update(ctx, UpdateOptions{}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid empty update, got %v", err)
	}
	if _, err := q.Update(ctx, UpdateOptions{MaxAttempts: 0}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid MaxAttempts, got %v", err)
	}
	if _, err := q.Update(ctx, UpdateOptions{VisibilityTimeout: 43201 * time.Second}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid visibility timeout, got %v", err)
	}
	if _, err := q.Update(ctx, UpdateOptions{Status: StatusDeleting}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid status, got %v", err)
	}
	if _, err := q.Redrive(ctx, RedriveOptions{}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid redrive, got %v", err)
	}
	if _, err := q.Redrive(ctx, RedriveOptions{All: true, MessageIDs: []string{"a"}}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid redrive, got %v", err)
	}
	if _, err := q.Ack(ctx, ""); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid message ID, got %v", err)
	}
	if _, err := q.DeadLetter(ctx, strings.Repeat("x", 256)); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid message ID, got %v", err)
	}
	if _, err := client.Queues(ctx, &ListOptions{PageSize: 101}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid pageSize, got %v", err)
	}
	if _, err := q.DeadLetters(ctx, &ListOptions{PageSize: 101}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid pageSize, got %v", err)
	}
	if _, err := q.StartConsume(ctx, func(context.Context, *Message) error { return nil }, &ConsumeOptions{Prefetch: 101}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid prefetch, got %v", err)
	}
	if _, err := q.StartConsume(ctx, func(context.Context, *Message) error { return nil }, &ConsumeOptions{LeaseDuration: 500 * time.Millisecond}); ErrorCodeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected invalid lease duration, got %v", err)
	}
}

func TestSendDuplicateAndDelivery(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "delivery")

	sent, err := q.Send(ctx, map[string]string{"to": "user@example.com"}, &SendOptions{
		MessageID: "order-42", GroupID: "customer-7", Headers: map[string]string{"source": "test"},
	})
	if err != nil || sent.MessageID != "order-42" || sent.Duplicate {
		t.Fatalf("send: %+v %v", sent, err)
	}
	again, err := q.Send(ctx, map[string]string{"to": "user@example.com"}, &SendOptions{MessageID: "order-42"})
	if err != nil || !again.Duplicate {
		t.Fatalf("expected duplicate: %+v %v", again, err)
	}
	if _, err := q.Send(ctx, "different", &SendOptions{MessageID: "order-42"}); ErrorCodeOf(err) != CodeAlreadyExists {
		t.Fatalf("expected already_exists, got %v", err)
	}

	var mu sync.Mutex
	var got *Message
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		got = m
		mu.Unlock()
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return got != nil
	})
	mu.Lock()
	message := got
	mu.Unlock()
	if !reflect.DeepEqual(message.Data, map[string]any{"to": "user@example.com"}) || message.ID != "order-42" ||
		message.Attempt != 1 || message.Headers["source"] != "test" || message.GroupID != "customer-7" {
		t.Fatalf("unexpected message: %+v", message)
	}
	var target struct {
		To string `json:"to"`
	}
	if err := message.Decode(&target); err != nil || target.To != "user@example.com" {
		t.Fatalf("decode: %v %+v", err, target)
	}
	_ = worker.Close(2 * time.Second)
	info, err := q.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Ready+info.InFlight+info.Delayed+info.DeadLettered != 0 {
		t.Fatalf("message was not settled: %+v", info)
	}
}

func TestTextBytesAndManagement(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "manage")

	if err := q.Create(ctx); ErrorCodeOf(err) != CodeAlreadyExists {
		t.Fatalf("expected already_exists, got %v", err)
	}
	updated, err := q.Update(ctx, UpdateOptions{MaxAttempts: 5, VisibilityTimeout: 120 * time.Second})
	if err != nil || updated.MaxAttempts != 5 || updated.VisibilityTimeout != 120*time.Second {
		t.Fatalf("update: %+v %v", updated, err)
	}
	var mu sync.Mutex
	var seen []string
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		seen = append(seen, fmt.Sprintf("%s:%v", m.ContentType, m.Data))
		mu.Unlock()
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "plain text", &SendOptions{MessageID: "m-text"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, []byte{1, 2, 3}, &SendOptions{MessageID: "m-bytes"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 2
	})
	_ = worker.Close(2 * time.Second)

	if err := q.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	info, err := q.Info(ctx)
	if err != nil || info.Status != StatusPaused {
		t.Fatalf("pause: %+v %v", info, err)
	}
	if _, err := q.Send(ctx, "blocked", nil); ErrorCodeOf(err) != CodeFailedPrecondition {
		t.Fatalf("expected failed_precondition, got %v", err)
	}
	if err := q.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	queues, err := client.Queues(ctx, &ListOptions{PageSize: 2})
	if err != nil || len(queues) != 1 || queues[0].Name != q.Name {
		t.Fatalf("queues: %+v %v", queues, err)
	}
	if err := q.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Info(ctx); ErrorCodeOf(err) != CodeNotFound {
		t.Fatalf("expected not_found after delete, got %v", err)
	}
}

func TestRetryNonRetryableAndDeadLetters(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "dead")

	var mu sync.Mutex
	var attempts []uint32
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		attempts = append(attempts, uint32(m.Attempt))
		mu.Unlock()
		if m.Attempt == 1 {
			return errors.New("try again")
		}
		return NonRetryable(errors.New("bad input"))
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, map[string]int{"order": 1}, &SendOptions{MessageID: "order-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "plain text", &SendOptions{MessageID: "order-2", MaxAttempts: 1}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(attempts) >= 3
	})
	_ = worker.Close(2 * time.Second)

	letters, err := q.DeadLetters(ctx, &ListOptions{PageSize: 1})
	if err != nil || len(letters) != 2 || letters[0].MessageID != "order-1" {
		t.Fatalf("dead letters: %+v %v", letters, err)
	}
	one, err := q.DeadLetter(ctx, "order-1")
	if err != nil || one.LastErrorMessage != "bad input" || !reflect.DeepEqual(one.Data, map[string]any{"order": float64(1)}) {
		t.Fatalf("dead letter: %+v %v", one, err)
	}
	two, err := q.DeadLetter(ctx, "order-2")
	if err != nil || two.Data != "plain text" {
		t.Fatalf("dead letter text: %+v %v", two, err)
	}
	count, err := q.Redrive(ctx, RedriveOptions{MessageIDs: []string{"order-1"}})
	if err != nil || count != 1 {
		t.Fatalf("redrive by ID: %d %v", count, err)
	}
	count, err = q.Redrive(ctx, RedriveOptions{All: true})
	if err != nil || count != 1 {
		t.Fatalf("redrive all: %d %v", count, err)
	}
	letters, err = q.DeadLetters(ctx, nil)
	if err != nil || len(letters) != 0 {
		t.Fatalf("expected no dead letters left: %+v %v", letters, err)
	}
}

func TestManualAckAndSettleByID(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "manual")

	var mu sync.Mutex
	var kept *Message
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		kept = m
		mu.Unlock()
		return nil
	}, &ConsumeOptions{ManualAck: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "a", &SendOptions{MessageID: "first"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return kept != nil
	})
	mu.Lock()
	msg := kept
	mu.Unlock()

	lease, err := q.ExtendLease(ctx, "first")
	if err != nil || !lease.Accepted || lease.LeaseUntil.Before(time.Now()) {
		t.Fatalf("extend lease: %+v %v", lease, err)
	}
	if err := msg.ExtendLease(ctx); err != nil {
		t.Fatal(err)
	}
	if err := msg.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := msg.Ack(ctx); err != nil {
		t.Fatalf("double ack should be a no-op: %v", err)
	}
	if err := msg.Nack(ctx, nil); ErrorCodeOf(err) != CodeFailedPrecondition {
		t.Fatalf("expected failed_precondition, got %v", err)
	}
	info, err := q.Info(ctx)
	if err != nil || info.InFlight != 0 || info.Ready != 0 {
		t.Fatalf("unexpected stats: %+v %v", info, err)
	}
	_ = worker.Close(2 * time.Second)

	// Settle by ID from outside the worker, including nack -> dead letters.
	if _, err := q.Send(ctx, "b", &SendOptions{MessageID: "m-nack"}); err != nil {
		t.Fatal(err)
	}
	worker, err = q.StartConsume(ctx, func(context.Context, *Message) error { return nil }, &ConsumeOptions{ManualAck: true})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		info, err := q.Info(ctx)
		return err == nil && info.InFlight == 1
	})
	accepted, err := q.Nack(ctx, "m-nack", &NackOptions{NoRetry: true, ErrorCode: "manual", ErrorMessage: "stopped by hand"})
	if err != nil || !accepted {
		t.Fatalf("nack by ID: %v %v", accepted, err)
	}
	dead, err := q.DeadLetter(ctx, "m-nack")
	if err != nil || dead.LastErrorCode != "manual" {
		t.Fatalf("dead letter after nack: %+v %v", dead, err)
	}
	_ = worker.Close(2 * time.Second)
}

func TestAutoExtendAndLeaseExpiry(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "lease")
	if _, err := q.Update(ctx, UpdateOptions{VisibilityTimeout: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "slow", &SendOptions{MessageID: "slow"}); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		calls.Add(1)
		time.Sleep(4500 * time.Millisecond)
		return nil
	}, &ConsumeOptions{AutoExtendLease: true, LeaseDuration: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 8*time.Second, func() bool {
		info, err := q.Info(ctx)
		return err == nil && info.InFlight == 0 && info.Ready == 0 && info.DeadLettered == 0
	})
	if calls.Load() != 1 {
		t.Fatalf("expected 1 handler call, got %d", calls.Load())
	}
	_ = worker.Close(2 * time.Second)
}

func TestLeaseNotRenewedByDefault(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "no-renew")
	if _, err := q.Update(ctx, UpdateOptions{VisibilityTimeout: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "slow", &SendOptions{MessageID: "slow"}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var attempts []int
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		attempts = append(attempts, m.Attempt)
		mu.Unlock()
		if m.Attempt == 2 {
			return m.Ack(ctx)
		}
		return nil
	}, &ConsumeOptions{ManualAck: true, LeaseDuration: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 8*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(attempts) == 2
	})
	_ = worker.Close(2 * time.Second)
}

func TestCloseWaitsForHandlersAndClientCloseStopsWorkers(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "shutdown")

	var finished atomic.Bool
	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		time.Sleep(300 * time.Millisecond)
		finished.Store(true)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "job", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, finished.Load)
	if err := worker.Close(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.Done():
	default:
		t.Fatal("worker not done after Close")
	}

	var seen atomic.Int32
	if _, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		seen.Add(1)
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "job2", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool { return seen.Load() == 1 })
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close should be a no-op: %v", err)
	}
}

func TestReconnectAfterStreamDrop(t *testing.T) {
	fake, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "reconnect")

	var mu sync.Mutex
	var seen []string
	var errorsCount int
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		first := len(seen) == 0
		seen = append(seen, m.ID)
		mu.Unlock()
		if first {
			fake.drop()
		}
		return nil
	}, &ConsumeOptions{OnError: func(error) { mu.Lock(); errorsCount++; mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "first", &SendOptions{MessageID: "first"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 1
	})
	time.Sleep(200 * time.Millisecond)
	if _, err := q.Send(ctx, "second", &SendOptions{MessageID: "second"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 2
	})
	_ = worker.Close(2 * time.Second)
	info, err := q.Info(ctx)
	if err != nil || info.InFlight != 0 || info.Ready != 0 {
		t.Fatalf("unexpected stats after reconnect: %+v %v", info, err)
	}
}

func TestHandlerPanicAndDecodeFailure(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	q := makeQueue(t, client, "panic")
	quiet := &ConsumeOptions{OnError: func(error) {}}

	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		panic("boom")
	}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Send(ctx, "x", &SendOptions{MessageID: "panic", MaxAttempts: 1}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		letters, err := q.DeadLetters(ctx, nil)
		return err == nil && len(letters) == 1
	})
	_ = worker.Close(2 * time.Second)

	// Invalid JSON with application/json content type is non-retryable.
	var called atomic.Bool
	worker, err = q.StartConsume(ctx, func(context.Context, *Message) error {
		called.Store(true)
		return nil
	}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.api.Publish(ctx, &pb.PublishRequest{
		Queue: q.Name, Payload: []byte("not-json"), ContentType: "application/json",
		MessageId: "bad-json",
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		letter, err := q.DeadLetter(ctx, "bad-json")
		return err == nil && letter.LastErrorCode == "NonRetryableError"
	})
	if called.Load() {
		t.Fatal("handler should not run for an invalid payload")
	}
	_ = worker.Close(2 * time.Second)
}

func TestRedriveChunksAndQueuePagination(t *testing.T) {
	_, client := startFake(t)
	ctx := context.Background()
	var created []string
	for i := 0; i < 5; i++ {
		q := makeQueue(t, client, fmt.Sprintf("page-%d", i))
		created = append(created, q.Name)
	}
	queues, err := client.Queues(ctx, &ListOptions{PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[string]bool)
	for _, q := range queues {
		found[q.Name] = true
	}
	for _, name := range created {
		if !found[name] {
			t.Fatalf("missing queue %s in paginated list", name)
		}
	}
	q := makeQueue(t, client, "chunks")
	for i := 0; i < 105; i++ {
		if _, err := q.Send(ctx, i, &SendOptions{MessageID: fmt.Sprintf("m-%03d", i), MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
	}
	worker, err := q.StartConsume(ctx, func(context.Context, *Message) error {
		return NonRetryable(errors.New("dead"))
	}, &ConsumeOptions{Prefetch: 20, OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, func() bool {
		letters, err := q.DeadLetters(ctx, nil)
		return err == nil && len(letters) == 105
	})
	_ = worker.Close(2 * time.Second)

	ids := make([]string, 0, 105)
	for i := 0; i < 105; i++ {
		ids = append(ids, fmt.Sprintf("m-%03d", i))
	}
	count, err := q.Redrive(ctx, RedriveOptions{MessageIDs: ids})
	if err != nil || count != 105 {
		t.Fatalf("redrive chunks: %d %v", count, err)
	}
}
