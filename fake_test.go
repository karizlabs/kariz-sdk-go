package kariz

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	pb "github.com/karizlabs/kariz-sdk-go/queuev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeServer is an in-memory implementation of the QueueService gRPC contract
// used to exercise the SDK without an external service.
type fakeServer struct {
	pb.UnimplementedQueueServiceServer

	mu       sync.Mutex
	queues   map[string]*fakeQueue
	subs     map[*fakeSub]struct{}
	tokenSeq int
	dropCh   chan struct{}
}

type fakeQueue struct {
	info     *pb.QueueInfo
	messages map[string]*fakeMessage
	order    []string
	dead     []string
}

type fakeMessage struct {
	id               string
	groupID          string
	contentType      string
	payload          []byte
	headers          map[string]string
	maxAttempts      uint32
	attempt          uint32
	redriveCount     uint32
	state            string // ready, delayed, in_flight, dead, acked
	availableAt      time.Time
	leaseUntil       time.Time
	token            string
	lastErrorCode    string
	lastErrorMessage string
	createdAt        time.Time
	deadLetteredAt   time.Time
}

type fakeSub struct {
	queue    string
	prefetch uint32
	wake     chan struct{}
	sent     map[string]string // message ID -> delivery token
}

func newFakeServer() *fakeServer {
	return &fakeServer{
		queues: make(map[string]*fakeQueue),
		subs:   make(map[*fakeSub]struct{}),
		dropCh: make(chan struct{}),
	}
}

// drop terminates all active Consume streams with an unavailable error.
func (s *fakeServer) drop() {
	s.mu.Lock()
	ch := s.dropCh
	s.dropCh = make(chan struct{})
	s.mu.Unlock()
	close(ch)
}

func (s *fakeServer) notifyLocked() {
	for sub := range s.subs {
		select {
		case sub.wake <- struct{}{}:
		default:
		}
	}
}

func (s *fakeServer) queueLocked(name string, create bool) (*fakeQueue, error) {
	q := s.queues[name]
	if q == nil && create {
		q = &fakeQueue{
			info: &pb.QueueInfo{
				Name:                     name,
				Status:                   "active",
				MaxAttempts:              5,
				VisibilityTimeoutSeconds: 60,
				CreatedAtUnixMs:          time.Now().UnixMilli(),
			},
			messages: make(map[string]*fakeMessage),
		}
		s.queues[name] = q
	}
	if q == nil {
		return nil, status.Error(codes.NotFound, "queue not found")
	}
	return q, nil
}

func (s *fakeServer) CreateQueue(_ context.Context, req *pb.CreateQueueRequest) (*pb.CreateQueueResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.queues[req.GetName()]; ok {
		return nil, status.Error(codes.AlreadyExists, "queue already exists")
	}
	q, _ := s.queueLocked(req.GetName(), true)
	return &pb.CreateQueueResponse{Name: q.info.Name, QueueId: "id-" + q.info.Name}, nil
}

func (s *fakeServer) Publish(_ context.Context, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), true)
	if err != nil {
		return nil, err
	}
	if q.info.Status != "active" {
		return nil, status.Error(codes.FailedPrecondition, "queue is paused")
	}
	id := req.GetMessageId()
	if old := q.messages[id]; old != nil {
		if string(old.payload) == string(req.GetPayload()) && old.contentType == req.GetContentType() {
			return &pb.PublishResponse{MessageId: id, Duplicate: true}, nil
		}
		return nil, status.Error(codes.AlreadyExists, "message ID already used")
	}
	available := time.Now()
	if req.GetDelaySeconds() > 0 {
		available = available.Add(time.Duration(req.GetDelaySeconds()) * time.Second)
	}
	if req.GetScheduledAt() != nil {
		available = req.GetScheduledAt().AsTime()
	}
	state := "ready"
	if available.After(time.Now()) {
		state = "delayed"
	}
	maxAttempts := q.info.MaxAttempts
	if req.MaxAttempts != nil {
		maxAttempts = req.GetMaxAttempts()
	}
	q.messages[id] = &fakeMessage{
		id:          id,
		groupID:     req.GetGroupId(),
		contentType: req.GetContentType(),
		payload:     req.GetPayload(),
		headers:     req.GetHeaders(),
		maxAttempts: maxAttempts,
		state:       state,
		availableAt: available,
		createdAt:   time.Now(),
	}
	q.order = append(q.order, id)
	s.notifyLocked()
	return &pb.PublishResponse{MessageId: id, Duplicate: false}, nil
}

func (s *fakeServer) Consume(stream pb.QueueService_ConsumeServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	subscribe := first.GetSubscribe()
	if subscribe == nil {
		return status.Error(codes.InvalidArgument, "first message must be subscribe")
	}
	s.mu.Lock()
	if _, err := s.queueLocked(subscribe.GetQueue(), false); err != nil {
		s.mu.Unlock()
		return err
	}
	dropCh := s.dropCh
	sub := &fakeSub{queue: subscribe.GetQueue(), prefetch: subscribe.GetPrefetch(), wake: make(chan struct{}, 1), sent: make(map[string]string)}
	if sub.prefetch == 0 {
		sub.prefetch = 1
	}
	s.subs[sub] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, sub)
		s.mu.Unlock()
	}()

	results := make(chan *pb.ConsumeResponse, 16)
	cmdErr := make(chan error, 1)
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				cmdErr <- err
				return
			}
			s.mu.Lock()
			var event *pb.ConsumeResponse
			switch cmd := req.GetCommand().(type) {
			case *pb.ConsumeRequest_Ack:
				accepted := s.ackTokenLocked(sub, cmd.Ack.GetDeliveryToken())
				event = &pb.ConsumeResponse{Event: &pb.ConsumeResponse_AckResult{AckResult: &pb.AckResult{DeliveryToken: cmd.Ack.GetDeliveryToken(), Accepted: accepted}}}
			case *pb.ConsumeRequest_Nack:
				accepted := s.nackTokenLocked(sub, cmd.Nack.GetDeliveryToken(), cmd.Nack.GetRetryable(), cmd.Nack.GetErrorCode(), cmd.Nack.GetErrorMessage())
				event = &pb.ConsumeResponse{Event: &pb.ConsumeResponse_NackResult{NackResult: &pb.NackResult{DeliveryToken: cmd.Nack.GetDeliveryToken(), Accepted: accepted}}}
			case *pb.ConsumeRequest_ExtendLease:
				accepted, until := s.extendTokenLocked(sub, cmd.ExtendLease.GetDeliveryToken())
				event = &pb.ConsumeResponse{Event: &pb.ConsumeResponse_ExtendLeaseResult{ExtendLeaseResult: &pb.ExtendLeaseResult{DeliveryToken: cmd.ExtendLease.GetDeliveryToken(), Accepted: accepted, LeaseUntilUnixMs: until}}}
			}
			s.notifyLocked()
			s.mu.Unlock()
			if event != nil {
				select {
				case results <- event:
				case <-stream.Context().Done():
					return
				}
			}
		}
	}()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := s.dispatch(stream, sub); err != nil {
			return err
		}
		select {
		case <-dropCh:
			return status.Error(codes.Unavailable, "connection dropped")
		case <-stream.Context().Done():
			return stream.Context().Err()
		case err := <-cmdErr:
			return err
		case event := <-results:
			if err := stream.Send(event); err != nil {
				return err
			}
		case <-sub.wake:
		case <-ticker.C:
		}
	}
}

func (s *fakeServer) dispatch(stream pb.QueueService_ConsumeServer, sub *fakeSub) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(sub.queue, false)
	if err != nil {
		return err
	}
	if q.info.Status != "active" {
		return nil
	}
	now := time.Now()
	for id, token := range sub.sent {
		msg := q.messages[id]
		if msg == nil || msg.token != token || msg.state != "in_flight" || !msg.leaseUntil.After(now) {
			delete(sub.sent, id)
		}
	}
	for _, id := range q.order {
		if uint32(len(sub.sent)) >= sub.prefetch {
			break
		}
		msg := q.messages[id]
		if msg == nil {
			continue
		}
		if _, already := sub.sent[id]; already {
			continue
		}
		if msg.state == "acked" || msg.state == "dead" {
			continue
		}
		if msg.state == "in_flight" && msg.leaseUntil.After(now) {
			continue
		}
		if (msg.state == "ready" || msg.state == "delayed") && msg.availableAt.After(now) {
			continue
		}
		if msg.state == "in_flight" {
			msg.attempt++
			if msg.attempt > msg.maxAttempts {
				s.deadLetterLocked(q, msg, "lease_expired", "lease expired")
				continue
			}
		}
		if msg.state != "in_flight" {
			msg.attempt++
		}
		s.tokenSeq++
		msg.token = fmt.Sprintf("tok-%d", s.tokenSeq)
		msg.state = "in_flight"
		msg.leaseUntil = now.Add(time.Duration(q.info.VisibilityTimeoutSeconds) * time.Second)
		sub.sent[id] = msg.token
		delivery := &pb.Delivery{
			MessageId:     msg.id,
			DeliveryToken: msg.token,
			Payload:       msg.payload,
			ContentType:   msg.contentType,
			Headers:       msg.headers,
			Attempt:       msg.attempt,
			GroupId:       msg.groupID,
		}
		if err := stream.Send(&pb.ConsumeResponse{Event: &pb.ConsumeResponse_Delivery{Delivery: delivery}}); err != nil {
			return err
		}
		s.notifyLocked()
	}
	return nil
}

func (s *fakeServer) deadLetterLocked(q *fakeQueue, msg *fakeMessage, code, text string) {
	msg.state = "dead"
	msg.lastErrorCode = code
	msg.lastErrorMessage = text
	msg.deadLetteredAt = time.Now()
	q.dead = append(q.dead, msg.id)
}

func (s *fakeServer) findTokenLocked(token string) (*fakeQueue, *fakeMessage) {
	for _, q := range s.queues {
		for _, msg := range q.messages {
			if msg.token == token {
				return q, msg
			}
		}
	}
	return nil, nil
}

func (s *fakeServer) ackTokenLocked(sub *fakeSub, token string) bool {
	q, msg := s.findTokenLocked(token)
	if q == nil || q.info.Name != sub.queue || msg == nil || msg.state != "in_flight" || msg.token != token || !msg.leaseUntil.After(time.Now()) {
		return false
	}
	msg.state = "acked"
	delete(sub.sent, msg.id)
	return true
}

func (s *fakeServer) nackTokenLocked(sub *fakeSub, token string, retryable bool, code, text string) bool {
	q, msg := s.findTokenLocked(token)
	if q == nil || q.info.Name != sub.queue || msg == nil || msg.state != "in_flight" || msg.token != token || !msg.leaseUntil.After(time.Now()) {
		return false
	}
	delete(sub.sent, msg.id)
	s.nackMessageLocked(q, msg, retryable, code, text)
	return true
}

func (s *fakeServer) nackMessageLocked(q *fakeQueue, msg *fakeMessage, retryable bool, code, text string) {
	if retryable && msg.attempt < msg.maxAttempts {
		msg.state = "ready"
		msg.availableAt = time.Now()
	} else {
		s.deadLetterLocked(q, msg, code, text)
	}
}

func (s *fakeServer) extendTokenLocked(sub *fakeSub, token string) (bool, int64) {
	q, msg := s.findTokenLocked(token)
	if q == nil || q.info.Name != sub.queue || msg == nil || msg.state != "in_flight" || msg.token != token || !msg.leaseUntil.After(time.Now()) {
		return false, 0
	}
	base := time.Now()
	if msg.leaseUntil.After(base) {
		base = msg.leaseUntil
	}
	msg.leaseUntil = base.Add(time.Duration(q.info.VisibilityTimeoutSeconds) * time.Second)
	return true, msg.leaseUntil.UnixMilli()
}

func (s *fakeServer) AckMessage(_ context.Context, req *pb.AckMessageRequest) (*pb.AckMessageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	msg := q.messages[req.GetMessageId()]
	if msg == nil {
		return nil, status.Error(codes.NotFound, "message not found")
	}
	if msg.state == "dead" {
		return nil, status.Error(codes.FailedPrecondition, "message is dead-lettered")
	}
	state := "acked"
	if msg.state == "acked" {
		state = "already_acked"
	}
	msg.state = "acked"
	for sub := range s.subs {
		delete(sub.sent, msg.id)
	}
	s.notifyLocked()
	return &pb.AckMessageResponse{State: state}, nil
}

func (s *fakeServer) NackMessage(_ context.Context, req *pb.NackMessageRequest) (*pb.NackMessageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	msg := q.messages[req.GetMessageId()]
	if msg == nil {
		return nil, status.Error(codes.NotFound, "message not found")
	}
	accepted := msg.state == "in_flight"
	if accepted {
		for sub := range s.subs {
			delete(sub.sent, msg.id)
		}
		s.nackMessageLocked(q, msg, req.GetRetryable(), req.GetErrorCode(), req.GetErrorMessage())
		s.notifyLocked()
	}
	return &pb.NackMessageResponse{Accepted: accepted}, nil
}

func (s *fakeServer) ExtendMessageLease(_ context.Context, req *pb.ExtendMessageLeaseRequest) (*pb.ExtendMessageLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	msg := q.messages[req.GetMessageId()]
	if msg == nil {
		return nil, status.Error(codes.NotFound, "message not found")
	}
	if msg.state != "in_flight" || !msg.leaseUntil.After(time.Now()) {
		return &pb.ExtendMessageLeaseResponse{Accepted: false}, nil
	}
	base := time.Now()
	if msg.leaseUntil.After(base) {
		base = msg.leaseUntil
	}
	msg.leaseUntil = base.Add(time.Duration(q.info.VisibilityTimeoutSeconds) * time.Second)
	s.notifyLocked()
	return &pb.ExtendMessageLeaseResponse{Accepted: true, LeaseUntilUnixMs: msg.leaseUntil.UnixMilli()}, nil
}

func (s *fakeServer) GetQueue(_ context.Context, req *pb.GetQueueRequest) (*pb.GetQueueResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	response := &pb.GetQueueResponse{Queue: q.info}
	now := time.Now()
	for _, msg := range q.messages {
		switch {
		case msg.state == "acked":
		case msg.state == "dead":
			response.DeadLettered++
		case msg.state == "in_flight" && !msg.leaseUntil.Before(now):
			response.InFlight++
		case msg.availableAt.After(now):
			response.Delayed++
		default:
			response.Ready++
		}
	}
	return response, nil
}

func (s *fakeServer) ListQueues(_ context.Context, req *pb.ListQueuesRequest) (*pb.ListQueuesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.queues))
	for name, q := range s.queues {
		if q.info.Status != "deleting" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	start := 0
	if req.GetPageToken() != "" {
		_, _ = fmt.Sscanf(req.GetPageToken(), "queues-%d", &start)
	}
	size := int(req.GetPageSize())
	if size == 0 {
		size = 50
	}
	end := min(start+size, len(names))
	response := &pb.ListQueuesResponse{}
	for _, name := range names[start:end] {
		response.Queues = append(response.Queues, s.queues[name].info)
	}
	if end < len(names) {
		response.NextPageToken = fmt.Sprintf("queues-%d", end)
	}
	return response, nil
}

func (s *fakeServer) UpdateQueue(_ context.Context, req *pb.UpdateQueueRequest) (*pb.QueueInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	if req.Status != nil {
		q.info.Status = req.GetStatus()
	}
	if req.MaxAttempts != nil {
		q.info.MaxAttempts = req.GetMaxAttempts()
	}
	if req.VisibilityTimeoutSeconds != nil {
		q.info.VisibilityTimeoutSeconds = req.GetVisibilityTimeoutSeconds()
	}
	s.notifyLocked()
	return q.info, nil
}

func (s *fakeServer) DeleteQueue(_ context.Context, req *pb.DeleteQueueRequest) (*pb.DeleteQueueResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.queueLocked(req.GetQueue(), false); err != nil {
		return nil, err
	}
	delete(s.queues, req.GetQueue())
	return &pb.DeleteQueueResponse{}, nil
}

func (s *fakeServer) ListDeadLetters(_ context.Context, req *pb.ListDeadLettersRequest) (*pb.ListDeadLettersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	start := 0
	if req.GetPageToken() != "" {
		_, _ = fmt.Sscanf(req.GetPageToken(), "dead-%d", &start)
	}
	size := int(req.GetPageSize())
	if size == 0 {
		size = 50
	}
	end := min(start+size, len(q.dead))
	response := &pb.ListDeadLettersResponse{}
	for _, id := range q.dead[start:end] {
		response.Messages = append(response.Messages, deadLetterProto(q.messages[id]))
	}
	if end < len(q.dead) {
		response.NextPageToken = fmt.Sprintf("dead-%d", end)
	}
	return response, nil
}

func deadLetterProto(msg *fakeMessage) *pb.DeadLetter {
	return &pb.DeadLetter{
		MessageId:            msg.id,
		GroupId:              msg.groupID,
		ContentType:          msg.contentType,
		PayloadSize:          uint64(len(msg.payload)),
		Headers:              msg.headers,
		AttemptCount:         msg.attempt,
		RedriveCount:         msg.redriveCount,
		LastErrorCode:        msg.lastErrorCode,
		LastErrorMessage:     msg.lastErrorMessage,
		DeadLetteredAtUnixMs: msg.deadLetteredAt.UnixMilli(),
		CreatedAtUnixMs:      msg.createdAt.UnixMilli(),
	}
}

func (s *fakeServer) GetDeadLetter(_ context.Context, req *pb.GetDeadLetterRequest) (*pb.GetDeadLetterResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	msg := q.messages[req.GetMessageId()]
	if msg == nil || msg.state != "dead" {
		return nil, status.Error(codes.NotFound, "dead letter not found")
	}
	return &pb.GetDeadLetterResponse{Message: deadLetterProto(msg), Payload: msg.payload}, nil
}

func (s *fakeServer) RedriveDeadLetters(_ context.Context, req *pb.RedriveDeadLettersRequest) (*pb.RedriveDeadLettersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(req.GetQueue(), false)
	if err != nil {
		return nil, err
	}
	count := 0
	if req.GetAll() {
		limit := 1000
		for _, id := range q.dead {
			if count >= limit {
				break
			}
			msg := q.messages[id]
			s.redriveLocked(msg)
			count++
		}
		q.dead = q.dead[count:]
		return &pb.RedriveDeadLettersResponse{Redriven: uint32(count), HasMore: len(q.dead) > 0}, nil
	}
	wanted := make(map[string]struct{}, len(req.GetMessageIds()))
	for _, id := range req.GetMessageIds() {
		wanted[id] = struct{}{}
	}
	remaining := make([]string, 0)
	for _, id := range q.dead {
		if _, ok := wanted[id]; !ok {
			remaining = append(remaining, id)
			continue
		}
		if count >= 100 {
			remaining = append(remaining, id)
			continue
		}
		s.redriveLocked(q.messages[id])
		count++
	}
	q.dead = remaining
	s.notifyLocked()
	return &pb.RedriveDeadLettersResponse{Redriven: uint32(count), HasMore: len(remaining) > 0}, nil
}

func (s *fakeServer) redriveLocked(msg *fakeMessage) {
	msg.state = "ready"
	msg.attempt = 0
	msg.redriveCount++
	msg.availableAt = time.Now()
	msg.lastErrorCode = ""
	msg.lastErrorMessage = ""
}

var _ pb.QueueServiceServer = (*fakeServer)(nil)
