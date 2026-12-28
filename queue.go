package kariz

import (
	"context"
	"crypto/rand"
	"regexp"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var queueNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,80}$`)

const maxDelaySeconds = 94608000 // 1095 days

// Queue is a handle to one queue. It does not call the server.
type Queue struct {
	client *Client
	Name   string
}

// Queue returns a handle to a queue. It validates the name and makes no RPC.
func (c *Client) Queue(name string) (*Queue, error) {
	if !queueNamePattern.MatchString(name) {
		return nil, invalid("queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen")
	}
	return &Queue{client: c, Name: name}, nil
}

func (q *Queue) validate() error {
	if !queueNamePattern.MatchString(q.Name) {
		return invalid("queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen")
	}
	return nil
}

func requireMessageID(messageID string) error {
	if len(messageID) < 1 || len(messageID) > 255 {
		return invalid("messageId must be 1 to 255 characters")
	}
	return nil
}

// SendOptions are all optional.
type SendOptions struct {
	// Makes retries safe: sending the same ID with the same content again is a
	// no-op. A random one is used when omitted.
	MessageID string
	// Messages with the same group are delivered one at a time, in order.
	GroupID string
	// Seconds before the message may be delivered. Cannot be combined with ScheduledAt.
	Delay time.Duration
	// Absolute delivery time. Cannot be combined with Delay.
	ScheduledAt time.Time
	// 1 to 50. When omitted, the queue's configured max attempts are used.
	MaxAttempts uint32
	Headers     map[string]string
}

// SendResult is the result of publishing a message.
type SendResult struct {
	MessageID string
	// True when this message ID was already sent before.
	Duplicate bool
}

// Send publishes a message. []byte and string are sent as they are, anything else as JSON.
func (q *Queue) Send(ctx context.Context, data any, options *SendOptions) (*SendResult, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	o := SendOptions{}
	if options != nil {
		o = *options
	}
	if o.Delay < 0 || o.Delay/time.Second > maxDelaySeconds {
		return nil, invalid("Delay must be between 0 and %d seconds", maxDelaySeconds)
	}
	if o.Delay > 0 && !o.ScheduledAt.IsZero() {
		return nil, invalid("use Delay or ScheduledAt, not both")
	}
	if o.MaxAttempts != 0 && (o.MaxAttempts < 1 || o.MaxAttempts > 50) {
		return nil, invalid("MaxAttempts must be between 1 and 50")
	}
	id := o.MessageID
	if id == "" {
		id = rand.Text()
	} else if err := requireMessageID(id); err != nil {
		return nil, err
	}
	payload, contentType, err := encode(data)
	if err != nil {
		return nil, err
	}
	request := &pb.PublishRequest{
		Queue:        q.Name,
		Payload:      payload,
		ContentType:  contentType,
		Headers:      o.Headers,
		MessageId:    id,
		GroupId:      o.GroupID,
		DelaySeconds: uint32(o.Delay / time.Second),
	}
	if o.MaxAttempts > 0 {
		request.MaxAttempts = &o.MaxAttempts
	}
	if !o.ScheduledAt.IsZero() {
		request.ScheduledAt = timestamppb.New(o.ScheduledAt)
	}
	response, err := call(ctx, q.client, q.client.api.Publish, request)
	if err != nil {
		return nil, err
	}
	return &SendResult{MessageID: response.MessageId, Duplicate: response.Duplicate}, nil
}

// AckState is the outcome of acknowledging a message by ID.
type AckState string

const (
	Acked        AckState = "acked"
	AlreadyAcked AckState = "already_acked"
)

// Ack completes a message by its ID, from any process. Needs queue:consume.
func (q *Queue) Ack(ctx context.Context, messageID string) (AckState, error) {
	if err := q.validate(); err != nil {
		return "", err
	}
	if err := requireMessageID(messageID); err != nil {
		return "", err
	}
	response, err := call(ctx, q.client, q.client.api.AckMessage, &pb.AckMessageRequest{Queue: q.Name, MessageId: messageID})
	if err != nil {
		return "", err
	}
	return AckState(response.State), nil
}

// NackOptions describes a failure. The zero value asks for a retry.
type NackOptions struct {
	// NoRetry sends the message straight to the dead letters.
	NoRetry      bool
	ErrorCode    string
	ErrorMessage string
}

// Nack rejects a message by ID. It returns false when the message is not in flight.
func (q *Queue) Nack(ctx context.Context, messageID string, options *NackOptions) (bool, error) {
	if err := q.validate(); err != nil {
		return false, err
	}
	if err := requireMessageID(messageID); err != nil {
		return false, err
	}
	o := NackOptions{}
	if options != nil {
		o = *options
	}
	response, err := call(ctx, q.client, q.client.api.NackMessage, &pb.NackMessageRequest{
		Queue:        q.Name,
		MessageId:    messageID,
		Retryable:    !o.NoRetry,
		ErrorCode:    limit(o.ErrorCode, 200),
		ErrorMessage: limit(o.ErrorMessage, 1000),
	})
	if err != nil {
		return false, err
	}
	return response.Accepted, nil
}

// LeaseResult is the outcome of extending a message's lease.
type LeaseResult struct {
	Accepted   bool
	LeaseUntil time.Time
}

// ExtendLease gives a message more processing time by its ID.
func (q *Queue) ExtendLease(ctx context.Context, messageID string) (*LeaseResult, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	if err := requireMessageID(messageID); err != nil {
		return nil, err
	}
	response, err := call(ctx, q.client, q.client.api.ExtendMessageLease, &pb.ExtendMessageLeaseRequest{Queue: q.Name, MessageId: messageID})
	if err != nil {
		return nil, err
	}
	return &LeaseResult{Accepted: response.Accepted, LeaseUntil: time.UnixMilli(response.LeaseUntilUnixMs)}, nil
}
