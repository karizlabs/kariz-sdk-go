package kariz

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// Keeps the ack when the connection drops. Runs only against a local Queue.
func TestDisconnectKeepsAck(t *testing.T) {
	url := testEnv("KARIZ_TEST_URL")
	key := testEnv("KARIZ_TEST_KEY")
	_, secure, err := parseTarget(url)
	if url == "" || key == "" || secure || !strings.HasPrefix(url, "localhost") {
		t.Skip("local KARIZ_TEST_URL and KARIZ_TEST_KEY are required")
	}
	_, upstreamPort, err := net.SplitHostPort(strings.TrimPrefix(strings.TrimPrefix(url, "http://"), "https://"))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	var mu sync.Mutex
	var open []net.Conn
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", upstreamPort))
			if err != nil {
				_ = in.Close()
				continue
			}
			mu.Lock()
			open = append(open, in, out)
			mu.Unlock()
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()

	client, err := New(Options{APIKey: key, URL: "http://" + listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q, err := client.Queue(testQueueName("node-drop"))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Create(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Delete(context.Background()) })
	if _, err := q.Send(ctx, 1, nil); err != nil {
		t.Fatal(err)
	}

	var seen []string
	worker, err := q.StartConsume(ctx, func(_ context.Context, m *Message) error {
		mu.Lock()
		first := len(seen) == 0
		if first {
			for _, conn := range open {
				_ = conn.Close()
			}
			open = nil
		}
		seen = append(seen, m.ID)
		mu.Unlock()
		if first {
			go func() { _, _ = q.Send(ctx, 2, nil) }()
		}
		return nil
	}, &ConsumeOptions{OnError: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 2
	})
	_ = worker.Close(2 * time.Second)
	info, err := q.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	distinct := len(seen) == 2 && seen[0] != seen[1]
	mu.Unlock()
	if info.InFlight != 0 || info.Ready != 0 || !distinct {
		t.Fatalf("unexpected state: %+v", info)
	}
}
