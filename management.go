package kariz

import (
	"context"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
)

// QueueStatus is the lifecycle state of a queue.
type QueueStatus string

const (
	StatusActive   QueueStatus = "active"
	StatusPaused   QueueStatus = "paused"
	StatusDeleting QueueStatus = "deleting"
)

// QueueInfo describes a queue's configuration.
type QueueInfo struct {
	Name              string
	Status            QueueStatus
	MaxAttempts       uint32
	VisibilityTimeout time.Duration
	CreatedAt         time.Time
}

// QueueStats extends QueueInfo with message counts.
type QueueStats struct {
	QueueInfo
	// Ready to be delivered now.
	Ready uint64
	// Waiting for a delay, a retry backoff or an earlier message of the same group.
	Delayed      uint64
	InFlight     uint64
	DeadLettered uint64
}

// ListOptions controls pagination when listing queues or dead letters.
type ListOptions struct {
	// How many items one request fetches (1 to 100). 0 uses the server default.
	// All pages are fetched.
	PageSize uint32
}

func (o ListOptions) validate() error {
	if o.PageSize > 100 {
		return invalid("pageSize must be an integer from 1 to 100")
	}
	return nil
}

// UpdateOptions changes only the fields that are not zero.
type UpdateOptions struct {
	Status QueueStatus // active or paused
	// 1 to 50. Applies to messages sent after the change.
	MaxAttempts uint32
	// 1 to 43200 seconds. Applies to deliveries after the change.
	VisibilityTimeout time.Duration
}

// DeadLetter describes a dead-lettered message.
type DeadLetter struct {
	MessageID        string
	GroupID          string
	ContentType      string
	PayloadSize      uint64
	Headers          map[string]string
	AttemptCount     uint32
	RedriveCount     uint32
	LastErrorCode    string
	LastErrorMessage string
	DeadLetteredAt   time.Time
	CreatedAt        time.Time
}

// DeadLetterWithData includes the decoded body of a dead-lettered message.
type DeadLetterWithData struct {
	*DeadLetter
	// Decoded like Message.Data: JSON values, strings, or raw bytes.
	Data any
	Body []byte
}

// RedriveOptions selects the dead letters to redrive: MessageIDs or All.
type RedriveOptions struct {
	MessageIDs []string
	All        bool
}

const redriveChunk = 100

func toQueueInfo(raw *pb.QueueInfo) *QueueInfo {
	return &QueueInfo{
		Name:              raw.GetName(),
		Status:            QueueStatus(raw.GetStatus()),
		MaxAttempts:       raw.GetMaxAttempts(),
		VisibilityTimeout: time.Duration(raw.GetVisibilityTimeoutSeconds()) * time.Second,
		CreatedAt:         time.UnixMilli(raw.GetCreatedAtUnixMs()),
	}
}

func toDeadLetter(raw *pb.DeadLetter) *DeadLetter {
	return &DeadLetter{
		MessageID:        raw.GetMessageId(),
		GroupID:          raw.GetGroupId(),
		ContentType:      raw.GetContentType(),
		PayloadSize:      raw.GetPayloadSize(),
		Headers:          raw.GetHeaders(),
		AttemptCount:     raw.GetAttemptCount(),
		RedriveCount:     raw.GetRedriveCount(),
		LastErrorCode:    raw.GetLastErrorCode(),
		LastErrorMessage: raw.GetLastErrorMessage(),
		DeadLetteredAt:   time.UnixMilli(raw.GetDeadLetteredAtUnixMs()),
		CreatedAt:        time.UnixMilli(raw.GetCreatedAtUnixMs()),
	}
}

// Queues lists every queue of the project. Needs queue:manage.
func (c *Client) Queues(ctx context.Context, options *ListOptions) ([]*QueueInfo, error) {
	o := ListOptions{}
	if options != nil {
		o = *options
	}
	if err := o.validate(); err != nil {
		return nil, err
	}
	var all []*QueueInfo
	request := &pb.ListQueuesRequest{PageSize: o.PageSize}
	for {
		page, err := call(ctx, c, c.api.ListQueues, request)
		if err != nil {
			return nil, err
		}
		for _, q := range page.GetQueues() {
			all = append(all, toQueueInfo(q))
		}
		if page.GetNextPageToken() == "" {
			return all, nil
		}
		request = &pb.ListQueuesRequest{PageSize: o.PageSize, PageToken: page.GetNextPageToken()}
	}
}

// Create creates the queue explicitly. Needs queue:create.
func (q *Queue) Create(ctx context.Context) error {
	if err := q.validate(); err != nil {
		return err
	}
	_, err := call(ctx, q.client, q.client.api.CreateQueue, &pb.CreateQueueRequest{Name: q.Name})
	return err
}

// Info returns settings and message counts. Needs queue:manage.
func (q *Queue) Info(ctx context.Context) (*QueueStats, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	response, err := call(ctx, q.client, q.client.api.GetQueue, &pb.GetQueueRequest{Queue: q.Name})
	if err != nil {
		return nil, err
	}
	return &QueueStats{
		QueueInfo:    *toQueueInfo(response.GetQueue()),
		Ready:        response.GetReady(),
		Delayed:      response.GetDelayed(),
		InFlight:     response.GetInFlight(),
		DeadLettered: response.GetDeadLettered(),
	}, nil
}

// Update changes queue settings and returns the updated information. Needs queue:manage.
func (q *Queue) Update(ctx context.Context, options UpdateOptions) (*QueueInfo, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	request := &pb.UpdateQueueRequest{Queue: q.Name}
	if options.Status != "" {
		if options.Status != StatusActive && options.Status != StatusPaused {
			return nil, invalid(`Status must be "active" or "paused"`)
		}
		status := string(options.Status)
		request.Status = &status
	}
	if options.MaxAttempts != 0 {
		if options.MaxAttempts < 1 || options.MaxAttempts > 50 {
			return nil, invalid("MaxAttempts must be an integer from 1 to 50")
		}
		request.MaxAttempts = &options.MaxAttempts
	}
	if options.VisibilityTimeout != 0 {
		if options.VisibilityTimeout < time.Second || options.VisibilityTimeout > 43200*time.Second || options.VisibilityTimeout%time.Second != 0 {
			return nil, invalid("VisibilityTimeout must be a whole number of seconds from 1 to 43200")
		}
		seconds := uint32(options.VisibilityTimeout / time.Second)
		request.VisibilityTimeoutSeconds = &seconds
	}
	if request.Status == nil && request.MaxAttempts == nil && request.VisibilityTimeoutSeconds == nil {
		return nil, invalid("update needs at least one option")
	}
	response, err := call(ctx, q.client, q.client.api.UpdateQueue, request)
	if err != nil {
		return nil, err
	}
	return toQueueInfo(response), nil
}

// Pause stops delivery and rejects new messages. Messages stay in the queue.
func (q *Queue) Pause(ctx context.Context) error {
	_, err := q.Update(ctx, UpdateOptions{Status: StatusPaused})
	return err
}

// Resume reactivates the queue.
func (q *Queue) Resume(ctx context.Context) error {
	_, err := q.Update(ctx, UpdateOptions{Status: StatusActive})
	return err
}

// Delete starts the deletion of the queue and all its messages; it finishes in the background.
func (q *Queue) Delete(ctx context.Context) error {
	if err := q.validate(); err != nil {
		return err
	}
	_, err := call(ctx, q.client, q.client.api.DeleteQueue, &pb.DeleteQueueRequest{Queue: q.Name})
	return err
}

// DeadLetters lists dead-lettered messages. Needs queue:manage.
func (q *Queue) DeadLetters(ctx context.Context, options *ListOptions) ([]*DeadLetter, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	o := ListOptions{}
	if options != nil {
		o = *options
	}
	if err := o.validate(); err != nil {
		return nil, err
	}
	var all []*DeadLetter
	request := &pb.ListDeadLettersRequest{Queue: q.Name, PageSize: o.PageSize}
	for {
		page, err := call(ctx, q.client, q.client.api.ListDeadLetters, request)
		if err != nil {
			return nil, err
		}
		for _, m := range page.GetMessages() {
			all = append(all, toDeadLetter(m))
		}
		if page.GetNextPageToken() == "" {
			return all, nil
		}
		request = &pb.ListDeadLettersRequest{Queue: q.Name, PageSize: o.PageSize, PageToken: page.GetNextPageToken()}
	}
}

// DeadLetter returns one dead-lettered message and its decoded body. Needs queue:manage.
func (q *Queue) DeadLetter(ctx context.Context, messageID string) (*DeadLetterWithData, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	if err := requireMessageID(messageID); err != nil {
		return nil, err
	}
	response, err := call(ctx, q.client, q.client.api.GetDeadLetter, &pb.GetDeadLetterRequest{Queue: q.Name, MessageId: messageID})
	if err != nil {
		return nil, err
	}
	letter := toDeadLetter(response.GetMessage())
	body := response.GetPayload()
	data, err := decode(body, letter.ContentType)
	if err != nil {
		data = body
	}
	return &DeadLetterWithData{DeadLetter: letter, Data: data, Body: body}, nil
}

// Redrive gives dead-lettered messages a new set of attempts. Returns how many
// were redriven. Needs queue:manage.
func (q *Queue) Redrive(ctx context.Context, options RedriveOptions) (int, error) {
	if err := q.validate(); err != nil {
		return 0, err
	}
	total := 0
	if options.All {
		if len(options.MessageIDs) > 0 {
			return 0, invalid("redrive needs messageIds or All, not both")
		}
		for {
			response, err := call(ctx, q.client, q.client.api.RedriveDeadLetters, &pb.RedriveDeadLettersRequest{Queue: q.Name, All: true})
			if err != nil {
				return total, err
			}
			total += int(response.GetRedriven())
			if !response.GetHasMore() || response.GetRedriven() == 0 {
				return total, nil
			}
		}
	}
	if len(options.MessageIDs) == 0 {
		return 0, invalid("redrive needs at least one message ID")
	}
	for _, id := range options.MessageIDs {
		if err := requireMessageID(id); err != nil {
			return 0, err
		}
	}
	for i := 0; i < len(options.MessageIDs); i += redriveChunk {
		end := min(i+redriveChunk, len(options.MessageIDs))
		response, err := call(ctx, q.client, q.client.api.RedriveDeadLetters, &pb.RedriveDeadLettersRequest{
			Queue:      q.Name,
			MessageIds: options.MessageIDs[i:end],
		})
		if err != nil {
			return total, err
		}
		total += int(response.GetRedriven())
	}
	return total, nil
}
