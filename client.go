// Package kariz is the official Go SDK for KARIZ Queue.
package kariz

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

const (
	defaultURL = "kariz.net:443"
	maxBytes   = 6 << 20
)

var schemePattern = regexp.MustCompile(`^(?i)(https?)://`)

// Options configures a Client. Empty fields use the environment or defaults.
type Options struct {
	// Defaults to the KARIZ_API_KEY environment variable.
	APIKey string
	// Defaults to KARIZ_URL, then KARIZ_QUEUE_URL, then kariz.net:443.
	URL string
	// Per-RPC deadline. Defaults to 30 seconds.
	Timeout time.Duration
}

// Client is safe for concurrent use. Create one and reuse it.
type Client struct {
	conn      *grpc.ClientConn
	api       pb.QueueServiceClient
	key       string
	timeout   time.Duration
	mu        sync.Mutex
	workers   map[*Worker]struct{}
	closeOnce sync.Once
	closeErr  error
}

// New creates a client. It reads KARIZ_API_KEY, KARIZ_URL and KARIZ_QUEUE_URL when not given.
func New(options Options) (*Client, error) {
	key := options.APIKey
	if key == "" {
		key = os.Getenv("KARIZ_API_KEY")
	}
	if key == "" {
		return nil, &Error{Code: CodeUnauthenticated, Message: "apiKey is missing: pass it or set KARIZ_API_KEY"}
	}
	url := options.URL
	if url == "" {
		url = os.Getenv("KARIZ_URL")
	}
	if url == "" {
		url = os.Getenv("KARIZ_QUEUE_URL")
	}
	if url == "" {
		url = defaultURL
	}
	address, secure, err := parseTarget(url)
	if err != nil {
		return nil, err
	}
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if secure {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxBytes), grpc.MaxCallSendMsgSize(maxBytes)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 310 * time.Second, Timeout: 20 * time.Second}),
		grpc.WithUserAgent("kariz-sdk-go"),
	)
	if err != nil {
		return nil, fromGRPC(err)
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	return &Client{conn: conn, api: pb.NewQueueServiceClient(conn), key: key, timeout: timeout, workers: make(map[*Worker]struct{})}, nil
}

func (c *Client) addWorker(w *Worker) {
	c.mu.Lock()
	c.workers[w] = struct{}{}
	c.mu.Unlock()
}

func (c *Client) removeWorker(w *Worker) {
	c.mu.Lock()
	delete(c.workers, w)
	c.mu.Unlock()
}

// Close stops all workers of this client, waits for their running handlers,
// then releases the connection. It is safe to call more than once.
func (c *Client) Close() error { return c.CloseWithTimeout(0) }

// CloseWithTimeout is like Close, but overrides every worker's handler wait
// timeout. Zero uses each worker's configured ShutdownTimeout.
func (c *Client) CloseWithTimeout(timeout time.Duration) error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		workers := make([]*Worker, 0, len(c.workers))
		for w := range c.workers {
			workers = append(workers, w)
		}
		c.mu.Unlock()
		var wg sync.WaitGroup
		for _, w := range workers {
			wg.Add(1)
			go func(w *Worker) {
				defer wg.Done()
				_ = w.Close(timeout)
			}(w)
		}
		wg.Wait()
		c.closeErr = c.conn.Close()
	})
	return c.closeErr
}

func (c *Client) auth(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.key)
}

// parseTarget resolves a URL or host:port into a gRPC target and TLS setting.
// TLS is used except for local endpoints, unless an explicit http:// or https://
// scheme selects it.
func parseTarget(raw string) (string, bool, error) {
	rest := strings.TrimSpace(raw)
	var scheme string
	if match := schemePattern.FindStringSubmatchIndex(rest); match != nil {
		scheme = strings.ToLower(rest[match[2]:match[3]])
		rest = rest[match[1]:]
	}
	rest = strings.TrimRight(rest, "/")
	if rest == "" {
		return "", false, invalid("url is empty")
	}
	var host, port string
	if strings.HasPrefix(rest, "[") {
		end := strings.IndexByte(rest, ']')
		if end < 0 {
			return "", false, invalid("invalid url: %q", raw)
		}
		host = rest[1:end]
		remainder := rest[end+1:]
		if strings.HasPrefix(remainder, ":") {
			port = remainder[1:]
		}
	} else if idx := strings.LastIndexByte(rest, ':'); idx >= 0 && !strings.Contains(rest[idx+1:], "/") {
		host, port = rest[:idx], rest[idx+1:]
	} else {
		host = rest
	}
	if host == "" {
		return "", false, invalid("url is empty")
	}
	local := host == "localhost" || host == "127.0.0.1" || host == "::1"
	secure := scheme == "https"
	if scheme == "" {
		secure = !local
	}
	if port == "" {
		if secure {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(host, port), secure, nil
}

func retryable(err error) bool {
	code := ErrorCodeOf(err)
	return code == CodeUnavailable || code == CodePermissionDenied
}

// call performs a unary RPC with retries of transient errors, using jittered
// exponential backoff. A fresh deadline is used for each attempt.
func call[Req, Res any](ctx context.Context, c *Client, method func(context.Context, Req, ...grpc.CallOption) (Res, error), request Req) (Res, error) {
	return callWithRetry(ctx, c, 4, 200*time.Millisecond, method, request)
}

func callWithRetry[Req, Res any](ctx context.Context, c *Client, attempts int, base time.Duration, method func(context.Context, Req, ...grpc.CallOption) (Res, error), request Req) (Res, error) {
	var zero Res
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		attemptCtx, cancel := context.WithTimeout(c.auth(ctx), c.timeout)
		response, err := method(attemptCtx, request)
		cancel()
		if err == nil {
			return response, nil
		}
		failure := fromGRPC(err)
		if attempt >= attempts || !retryable(failure) || ctx.Err() != nil {
			return zero, failure
		}
		select {
		case <-ctx.Done():
			return zero, errors.Join(ctx.Err(), failure)
		case <-time.After(jitter(base * time.Duration(1<<(attempt-1)))):
		}
	}
}
