package kariz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
)

const (
	statusOpen   = "open"
	statusAcked  = "acked"
	statusNacked = "nacked"

	routineSession = 10 * time.Second
)

// Message is one delivery.
type Message struct {
	ID string
	// JSON is decoded, text is a string, anything else is raw bytes.
	Data        any
	Body        []byte
	ContentType string
	Headers     map[string]string
	// 1 on the first delivery.
	Attempt int
	GroupID string

	queue          *Queue
	stopKeeper     func()
	mu             sync.Mutex
	status         string
	pendingDone    chan struct{}
	pendingErr     error
	keeper         *leaseKeeper
	handlerRunning bool
}

// Decode unmarshals the JSON body into target. A failure is not retryable.
func (m *Message) Decode(target any) error {
	if err := json.Unmarshal(m.Body, target); err != nil {
		return NonRetryable(fmt.Errorf("decode message: %w", err))
	}
	return nil
}

func (m *Message) settle(target string, run func() error) error {
	m.mu.Lock()
	if m.status == target {
		done, err := m.pendingDone, m.pendingErr
		m.mu.Unlock()
		if done != nil {
			<-done
		}
		return err
	}
	if m.status != statusOpen {
		m.mu.Unlock()
		return &Error{Code: CodeFailedPrecondition, Message: "the message was already " + m.status}
	}
	m.status = target
	done := make(chan struct{})
	m.pendingDone = done
	stop := m.stopKeeper
	m.mu.Unlock()
	if stop != nil {
		stop()
	}

	err := fromGRPC(run())
	m.mu.Lock()
	if err != nil {
		m.status = statusOpen
		m.pendingDone = nil
		m.pendingErr = nil
	} else {
		m.pendingErr = err
	}
	close(done)
	m.mu.Unlock()
	return err
}

// Ack completes the message. Calling it again is a no-op.
func (m *Message) Ack(ctx context.Context) error {
	return m.settle(statusAcked, func() error {
		_, err := callWithRetry(ctx, m.queue.client, 5, 300*time.Millisecond, m.queue.client.api.AckMessage,
			&pb.AckMessageRequest{Queue: m.queue.Name, MessageId: m.ID})
		return err
	})
}

// Nack gives the message back: it is retried, or with NoRetry it goes straight
// to the dead letters.
func (m *Message) Nack(ctx context.Context, options *NackOptions) error {
	o := NackOptions{}
	if options != nil {
		o = *options
	}
	return m.settle(statusNacked, func() error {
		response, err := callWithRetry(ctx, m.queue.client, 5, 300*time.Millisecond, m.queue.client.api.NackMessage,
			&pb.NackMessageRequest{
				Queue:        m.queue.Name,
				MessageId:    m.ID,
				Retryable:    !o.NoRetry,
				ErrorCode:    limit(o.ErrorCode, 200),
				ErrorMessage: limit(o.ErrorMessage, 1000),
			})
		if err != nil {
			return err
		}
		if !response.GetAccepted() {
			return &Error{Code: CodeFailedPrecondition, Message: "the message is not in flight"}
		}
		return nil
	})
}

// ExtendLease adds the queue's visibility timeout to the lease once.
func (m *Message) ExtendLease(ctx context.Context) error {
	m.mu.Lock()
	if m.status != statusOpen {
		m.mu.Unlock()
		return &Error{Code: CodeFailedPrecondition, Message: "the message was already " + m.status}
	}
	m.mu.Unlock()
	response, err := callWithRetry(ctx, m.queue.client, 5, 300*time.Millisecond, m.queue.client.api.ExtendMessageLease,
		&pb.ExtendMessageLeaseRequest{Queue: m.queue.Name, MessageId: m.ID})
	if err != nil {
		return err
	}
	if !response.GetAccepted() {
		return &Error{Code: CodeFailedPrecondition, Message: "the message is not in flight or its lease has expired"}
	}
	return nil
}

// Handler processes a message. With auto-ack (the default), returning nil
// acknowledges it and returning an error retries it (or dead-letters it when
// wrapped with NonRetryable). With ManualAck, the handler settles it itself.
type Handler func(ctx context.Context, message *Message) error

// ConsumeOptions are all optional.
type ConsumeOptions struct {
	// How many messages are handled at the same time, 1 to 100. Default 1.
	Prefetch int
	// false (default): returning acknowledges the message and returning an error gives it back.
	// true: the SDK never settles for you; call message.Ack or message.Nack, or queue.Ack / queue.Nack by ID.
	// A message left open keeps its prefetch slot and returns to the queue if its lease expires.
	ManualAck bool
	// Renews the lease of a message until it is settled. Default false.
	AutoExtendLease bool
	// Expected queue lease duration, used to schedule automatic renewals. Default 60 seconds.
	LeaseDuration time.Duration
	// How long Shutdown / Close waits for running handlers. Default 30 seconds.
	ShutdownTimeout time.Duration
	// Connection problems and settlement warnings. Defaults to slog.Error.
	OnError func(error)
}

// Worker is a running consumer.
type Worker struct {
	done           chan struct{}
	shutdown       func(timeout time.Duration) error
	defaultTimeout time.Duration
	client         *Client
}

// Done is closed when the worker has stopped.
func (w *Worker) Done() <-chan struct{} { return w.done }

// Close waits for running handlers (up to timeout, or the configured
// ShutdownTimeout, default 30 seconds), then disconnects. It is safe to call
// more than once.
func (w *Worker) Close(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = w.defaultTimeout
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return w.shutdown(timeout)
}

// IsRoutineDisconnect reports whether a stream failure is a silent reconnect:
// a connection that worked for a while and then dropped (idle timeout, proxy or
// server restart).
func IsRoutineDisconnect(code ErrorCode, lived time.Duration) bool {
	return lived >= routineSession && (code == CodeUnavailable || code == CodeUnknown || code == CodeTimeout)
}

func errorCode(err error) string {
	if IsNonRetryable(err) {
		return "NonRetryableError"
	}
	name := "Error"
	if t := reflect.TypeOf(err); t != nil {
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.PkgPath() != "" && t.PkgPath() != "errors" {
			if t.Name() != "" {
				name = t.Name()
			} else {
				name = t.String()
			}
		}
	}
	return limit(name, 200)
}

type leaseKeeper struct {
	mu        sync.Mutex
	timer     *time.Timer
	stopped   bool
	expiresAt time.Time
	leaseMs   time.Duration
	extend    func() (bool, error)
	onError   func(error)
	onLost    func()
}

func newLeaseKeeper(extend func() (bool, error), leaseMs time.Duration, onError func(error), onLost func()) *leaseKeeper {
	k := &leaseKeeper{
		expiresAt: time.Now().Add(leaseMs),
		leaseMs:   leaseMs,
		extend:    extend,
		onError:   onError,
		onLost:    onLost,
	}
	k.schedule()
	return k
}

func (k *leaseKeeper) schedule() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.stopped {
		return
	}
	wait := max(500*time.Millisecond, k.expiresAt.Add(-k.leaseMs/3).Sub(time.Now()))
	k.timer = time.AfterFunc(wait, k.tick)
}

func (k *leaseKeeper) tick() {
	k.mu.Lock()
	if k.stopped {
		k.mu.Unlock()
		return
	}
	k.mu.Unlock()

	accepted, err := k.extend()
	k.mu.Lock()
	if k.stopped {
		k.mu.Unlock()
		return
	}
	if err != nil {
		k.mu.Unlock()
		k.onError(fromGRPC(err))
		k.schedule()
		return
	}
	if !accepted {
		k.stopped = true
		k.mu.Unlock()
		k.onLost()
		return
	}
	k.expiresAt = k.expiresAt.Add(k.leaseMs)
	k.mu.Unlock()
	k.schedule()
}

func (k *leaseKeeper) stop() {
	k.mu.Lock()
	k.stopped = true
	if k.timer != nil {
		k.timer.Stop()
	}
	k.mu.Unlock()
}

type consumerWorker struct {
	queue      *Queue
	client     *Client
	handler    Handler
	prefetch   int
	manualAck  bool
	autoExtend bool
	leaseMs    time.Duration
	onError    func(error)

	work       context.Context // lives until the worker loop exits; used by handlers
	cancelWork context.CancelFunc
	stop       context.Context // canceled on shutdown; ends the consume stream and retry loop
	cancelStop context.CancelFunc
	closing    bool
	loopDone   chan struct{}

	mu       sync.Mutex
	inflight int
	idle     chan struct{}
	keepers  map[*leaseKeeper]struct{}
}

// StartConsume starts a worker in the background and returns its handle.
// Closing the Client stops all of its workers.
func (q *Queue) StartConsume(ctx context.Context, handler Handler, options *ConsumeOptions) (*Worker, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, invalid("handler is required")
	}
	o := ConsumeOptions{}
	if options != nil {
		o = *options
	}
	if o.Prefetch == 0 {
		o.Prefetch = 1
	}
	if o.Prefetch < 1 || o.Prefetch > 100 {
		return nil, invalid("prefetch must be an integer from 1 to 100")
	}
	if o.LeaseDuration == 0 {
		o.LeaseDuration = 60 * time.Second
	}
	if o.LeaseDuration < time.Second {
		return nil, invalid("LeaseDuration must be at least 1 second")
	}
	if o.ShutdownTimeout == 0 {
		o.ShutdownTimeout = 30 * time.Second
	}
	if o.OnError == nil {
		logger := slog.Default()
		o.OnError = func(err error) { logger.Error("kariz consumer", "queue", q.Name, "error", err) }
	}

	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	stop, cancelStop := context.WithCancel(work)
	c := &consumerWorker{
		queue:      q,
		client:     q.client,
		handler:    handler,
		prefetch:   o.Prefetch,
		manualAck:  o.ManualAck,
		autoExtend: o.AutoExtendLease,
		leaseMs:    o.LeaseDuration,
		onError:    o.OnError,
		work:       work,
		cancelWork: cancelWork,
		stop:       stop,
		cancelStop: cancelStop,
		loopDone:   make(chan struct{}),
		idle:       make(chan struct{}),
		keepers:    make(map[*leaseKeeper]struct{}),
	}
	done := make(chan struct{})
	w := &Worker{done: done, defaultTimeout: o.ShutdownTimeout, client: q.client}
	w.shutdown = func(timeout time.Duration) error {
		c.shutdown(timeout)
		return nil
	}
	q.client.addWorker(w)
	go func() {
		c.run()
		cancelStop()
		cancelWork()
		close(c.loopDone)
		q.client.removeWorker(w)
		close(done)
	}()
	return w, nil
}

// Consume runs handler for each message until ctx is canceled. It then waits
// for running handlers (up to ShutdownTimeout) and returns nil. It reconnects
// after temporary connection problems.
func (q *Queue) Consume(ctx context.Context, handler Handler, options *ConsumeOptions) error {
	worker, err := q.StartConsume(ctx, handler, options)
	if err != nil {
		return err
	}
	select {
	case <-worker.Done():
	case <-ctx.Done():
		_ = worker.Close(0)
		<-worker.Done()
	}
	return nil
}

func (c *consumerWorker) shutdown(timeout time.Duration) {
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()

	c.waitIdle(timeout)
	c.stopKeepers()
	c.cancelStop()
	<-c.loopDone
}

func (c *consumerWorker) waitIdle(timeout time.Duration) {
	c.mu.Lock()
	if c.inflight == 0 {
		c.mu.Unlock()
		return
	}
	idle := c.idle
	c.mu.Unlock()
	select {
	case <-idle:
	case <-time.After(timeout):
		c.onError(errors.New("kariz: shutdown timeout, handlers still running"))
	}
}

func (c *consumerWorker) stopKeepers() {
	c.mu.Lock()
	keepers := make([]*leaseKeeper, 0, len(c.keepers))
	for k := range c.keepers {
		keepers = append(keepers, k)
	}
	c.keepers = make(map[*leaseKeeper]struct{})
	c.mu.Unlock()
	for _, k := range keepers {
		k.stop()
	}
}

func (c *consumerWorker) report(err error) {
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	if closing && ErrorCodeOf(err) == CodeUnknown {
		return
	}
	defer func() {
		_ = recover() // a failing error handler must not stop the worker
	}()
	c.onError(err)
}

func (c *consumerWorker) run() {
	delay := 500 * time.Millisecond
	for c.stop.Err() == nil {
		started := time.Now()
		received, err := c.session()
		if c.stop.Err() != nil {
			return
		}
		if err != nil {
			failure := ErrorCodeOf(err)
			if !IsRoutineDisconnect(failure, time.Since(started)) {
				c.report(fromGRPC(err))
			}
			if failure == CodeInvalidArgument {
				c.mu.Lock()
				c.closing = true
				c.mu.Unlock()
				return
			}
		}
		if received || time.Since(started) > routineSession {
			delay = 500 * time.Millisecond
		}
		sleep(c.stop, jitter(delay))
		delay = min(delay*2, 15*time.Second)
	}
}

func (c *consumerWorker) session() (bool, error) {
	streamCtx, cancel := context.WithCancel(c.client.auth(c.stop))
	defer cancel()

	stream, err := c.client.api.Consume(streamCtx)
	if err != nil {
		return false, err
	}
	subscribe := &pb.ConsumeRequest{Command: &pb.ConsumeRequest_Subscribe{
		Subscribe: &pb.Subscribe{Queue: c.queue.Name, Prefetch: uint32(c.prefetch)},
	}}
	if err := stream.Send(subscribe); err != nil {
		_, recvErr := stream.Recv()
		if recvErr != nil {
			return false, recvErr
		}
		return false, err
	}
	received := false
	for {
		response, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return received, nil
			}
			return received, err
		}
		received = true
		c.onEvent(response)
	}
}

func (c *consumerWorker) onEvent(response *pb.ConsumeResponse) {
	switch event := response.GetEvent().(type) {
	case *pb.ConsumeResponse_Delivery:
		c.onDelivery(event.Delivery)
	case *pb.ConsumeResponse_AckResult:
		if !event.AckResult.GetAccepted() {
			c.report(&Error{Code: CodeFailedPrecondition, Message: "the server did not accept the settlement: the message lease had expired"})
		}
	case *pb.ConsumeResponse_NackResult:
		if !event.NackResult.GetAccepted() {
			c.report(&Error{Code: CodeFailedPrecondition, Message: "the server did not accept the settlement: the message lease had expired"})
		}
	}
}

func (c *consumerWorker) onDelivery(delivery *pb.Delivery) {
	c.mu.Lock()
	closing := c.closing
	if !closing {
		c.inflight++
	}
	c.mu.Unlock()

	if closing {
		go func() {
			_, err := callWithRetry(c.work, c.client, 5, 300*time.Millisecond, c.client.api.NackMessage, &pb.NackMessageRequest{
				Queue:        c.queue.Name,
				MessageId:    delivery.GetMessageId(),
				Retryable:    true,
				ErrorCode:    "worker_closing",
				ErrorMessage: "worker is shutting down",
			})
			if err != nil {
				c.report(err)
			}
		}()
		return
	}
	go func() {
		defer func() {
			c.mu.Lock()
			c.inflight--
			if c.inflight == 0 {
				close(c.idle)
				c.idle = make(chan struct{})
			}
			c.mu.Unlock()
		}()
		c.process(c.newMessage(delivery))
	}()
}

func (c *consumerWorker) newMessage(delivery *pb.Delivery) (*Message, error) {
	body := delivery.GetPayload()
	data, err := decode(body, delivery.GetContentType())
	var decodeErr error
	if err != nil {
		decodeErr = &NonRetryableError{Err: fmt.Errorf("payload is not valid for its content type: %w", err)}
	}
	msg := &Message{
		ID:             delivery.GetMessageId(),
		Data:           data,
		Body:           body,
		ContentType:    delivery.GetContentType(),
		Headers:        delivery.GetHeaders(),
		Attempt:        int(delivery.GetAttempt()),
		GroupID:        delivery.GetGroupId(),
		queue:          c.queue,
		status:         statusOpen,
		handlerRunning: true,
	}
	msg.stopKeeper = func() { c.removeKeeper(msg) }
	return msg, decodeErr
}

func (c *consumerWorker) addKeeper(msg *Message, k *leaseKeeper) {
	c.mu.Lock()
	c.keepers[k] = struct{}{}
	msg.mu.Lock()
	msg.keeper = k
	msg.mu.Unlock()
	c.mu.Unlock()
}

func (c *consumerWorker) removeKeeper(msg *Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	msg.mu.Lock()
	k := msg.keeper
	msg.keeper = nil
	msg.mu.Unlock()
	if k != nil {
		k.stop()
		delete(c.keepers, k)
	}
}

func (c *consumerWorker) process(msg *Message, decodeErr error) {
	if c.autoExtend {
		k := newLeaseKeeper(func() (bool, error) {
			response, err := callWithRetry(c.work, c.client, 5, 300*time.Millisecond, c.client.api.ExtendMessageLease,
				&pb.ExtendMessageLeaseRequest{Queue: c.queue.Name, MessageId: msg.ID})
			if err != nil {
				return false, err
			}
			return response.GetAccepted(), nil
		}, c.leaseMs,
			func(err error) { c.report(err) },
			func() {
				msg.mu.Lock()
				running := msg.handlerRunning
				msg.mu.Unlock()
				if running {
					c.report(&Error{Code: CodeFailedPrecondition, Message: "lease was lost; the message may be processed again"})
				}
				c.removeKeeper(msg)
			})
		c.addKeeper(msg, k)
	}

	var handlerErr error
	if decodeErr != nil {
		handlerErr = decodeErr
	} else {
		handlerErr = func() (err error) {
			defer func() {
				if value := recover(); value != nil {
					err = fmt.Errorf("handler panic: %v", value)
				}
			}()
			return c.handler(c.work, msg)
		}()
	}
	msg.mu.Lock()
	msg.handlerRunning = false
	pending := msg.pendingDone
	msg.mu.Unlock()
	if pending != nil {
		<-pending
	}

	if c.manualAck {
		if handlerErr != nil {
			c.report(fmt.Errorf("handler for message %s failed and ManualAck is on, so the message stays open: %w", msg.ID, handlerErr))
		}
		return
	}

	msg.mu.Lock()
	status := msg.status
	msg.mu.Unlock()
	if status != statusOpen {
		if handlerErr != nil {
			c.report(handlerErr)
		}
		return
	}
	if handlerErr == nil {
		if err := msg.Ack(c.work); err != nil {
			c.report(err)
		}
		return
	}
	options := &NackOptions{
		NoRetry:      IsNonRetryable(handlerErr),
		ErrorCode:    errorCode(handlerErr),
		ErrorMessage: limit(strings.TrimSpace(handlerErr.Error()), 1000),
	}
	if err := msg.Nack(c.work, options); err != nil {
		c.report(err)
	}
}
