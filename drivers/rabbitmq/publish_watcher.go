package rabbitmq

import (
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/bktrung/brokerkit/driver"
)

// publishWatcher owns basic.return and channel-close events for one publish channel. Confirms need
// no owner, because the client routes each one to its DeferredConfirmation. basic.return carries no
// delivery tag, only the MessageId, so calls sharing the channel register their ids first and
// duplicate live MessageIds on one channel are refused.
//
// amqp091-go dispatches a message's return before its confirm from the single reader goroutine, so
// draining both streams before answering any request ensures settle sees every return for resolved
// confirmations. Without the drain: the reader buffers return R for message M and then acks M; the
// call waiting on M wakes and asks to settle; the watcher's select finds R and the request both
// ready and may take the request first. The call would then report an unroutable message as
// published.
//
// done closes when the watcher exits: its channel has closed and no ids are registered. shut closes
// once the watcher has seen the channel close and has read the reason, if there is one.
type publishWatcher struct {
	requests chan watcherRequest
	done     chan struct{}
	shut     chan struct{}
}

type watcherOp int

const (
	watchRegister watcherOp = iota
	watchSettle
	watchRelease
)

type watcherRequest struct {
	op    watcherOp
	ids   []string
	reply chan watcherReply
}

// watcherReply answers a register or a settle. For a register, live is false when the channel has
// closed, and busy closes when the call holding one of the ids releases it.
type watcherReply struct {
	live     bool
	busy     <-chan struct{}
	returned map[string]error
	closed   bool
	shared   bool
	closeErr error
}

type watcherRegistration struct {
	returned error
	released chan struct{} // lazily allocated when another caller waits on this id
}

func startPublishWatcher(c *conn, returns <-chan amqp.Return, closes <-chan *amqp.Error) *publishWatcher {
	w := &publishWatcher{
		requests: make(chan watcherRequest),
		done:     make(chan struct{}),
		shut:     make(chan struct{}),
	}
	work := func() { w.run(returns, closes) }
	if !c.startDetached(work) {
		work()
	}
	return w
}

func (w *publishWatcher) run(returns <-chan amqp.Return, closes <-chan *amqp.Error) {
	defer close(w.done)
	state := watcherState{
		registered: make(map[string]*watcherRegistration),
		returns:    returns,
		closes:     closes,
		shut:       w.shut,
	}
	for state.returns != nil || len(state.registered) != 0 {
		select {
		case item, ok := <-state.returns:
			state.takeReturn(item, ok)
		case reason, ok := <-state.closes:
			state.takeClose(reason, ok)
		case request := <-w.requests:
			state.answer(request)
		}
	}
}

func (w *publishWatcher) register(ids []string) (busy <-chan struct{}, live bool) {
	reply, served := w.ask(watchRegister, ids)
	if !served || !reply.live {
		return nil, false
	}
	return reply.busy, true
}

// settle releases ids and reports their returns and whether the channel closed. The returns are
// complete only for messages whose confirm has already resolved.
func (w *publishWatcher) settle(ids []string) watcherReply {
	reply, served := w.ask(watchSettle, ids)
	if !served {
		return watcherReply{closed: true, closeErr: classify("publish", driver.KindTransient, amqp.ErrClosed)}
	}
	return reply
}

func (w *publishWatcher) release(ids []string) {
	select {
	case w.requests <- watcherRequest{op: watchRelease, ids: ids}:
	case <-w.done:
	}
}

func (w *publishWatcher) ask(op watcherOp, ids []string) (watcherReply, bool) {
	request := watcherRequest{op: op, ids: ids, reply: make(chan watcherReply, 1)}
	select {
	case w.requests <- request:
		return <-request.reply, true
	case <-w.done:
		return watcherReply{}, false
	}
}

type watcherState struct {
	registered  map[string]*watcherRegistration
	returns     <-chan amqp.Return
	closes      <-chan *amqp.Error
	closed      bool
	overlapping bool
	closeReason *amqp.Error
	shut        chan struct{}
}

func (s *watcherState) takeReturn(item amqp.Return, ok bool) {
	if !ok {
		s.returns = nil
		s.markClosed()
		return
	}
	// A return for an id nobody holds belongs to a call that has already left.
	if registration := s.registered[item.MessageId]; registration != nil && registration.returned == nil {
		registration.returned = returnedPublishError(item)
	}
}

func (s *watcherState) takeClose(reason *amqp.Error, ok bool) {
	if !ok {
		s.closes = nil
	} else if reason != nil {
		s.closeReason = reason
	}
	s.markClosed()
}

// markClosed drains before closing shut because the client sends the close reason before closing returns.
func (s *watcherState) markClosed() {
	if s.closed {
		return
	}
	s.closed = true
	s.drain()
	if s.shut != nil {
		close(s.shut)
	}
}

func (s *watcherState) drain() {
	for s.returns != nil || s.closes != nil {
		select {
		case item, ok := <-s.returns:
			s.takeReturn(item, ok)
		case reason, ok := <-s.closes:
			s.takeClose(reason, ok)
		default:
			return
		}
	}
}

func (s *watcherState) answer(request watcherRequest) {
	s.drain()
	s.serve(request)
}

func (s *watcherState) serve(request watcherRequest) {
	switch request.op {
	case watchRegister:
		request.reply <- s.registerIDs(request.ids)
	case watchSettle:
		reply := watcherReply{closed: s.closed, shared: s.overlapping}
		for _, id := range request.ids {
			if registration := s.registered[id]; registration != nil && registration.returned != nil {
				if reply.returned == nil {
					reply.returned = make(map[string]error)
				}
				reply.returned[id] = registration.returned
			}
		}
		s.unregister(request.ids)
		if s.closed {
			reply.closeErr = s.closeError()
		}
		request.reply <- reply
	case watchRelease:
		s.unregister(request.ids)
	}
}

// registerIDs reserves all ids or none so a waiter never leaks partial reservations.
func (s *watcherState) registerIDs(ids []string) watcherReply {
	if s.closed {
		return watcherReply{}
	}
	for _, id := range ids {
		if held := s.registered[id]; held != nil {
			if held.released == nil {
				held.released = make(chan struct{})
			}
			return watcherReply{live: true, busy: held.released}
		}
	}
	if len(s.registered) != 0 {
		s.overlapping = true
	}
	for _, id := range ids {
		s.registered[id] = &watcherRegistration{}
	}
	return watcherReply{live: true}
}

func (s *watcherState) unregister(ids []string) {
	for _, id := range ids {
		registration := s.registered[id]
		if registration == nil {
			continue
		}
		if registration.released != nil {
			close(registration.released)
		}
		delete(s.registered, id)
	}
	if !s.closed && len(s.registered) == 0 {
		s.overlapping = false
	}
}

// closeError falls back to ErrClosed for a close without a reason, such as a clean shutdown.
func (s *watcherState) closeError() error {
	if s.closeReason != nil {
		return classifyPublishClose(s.closeReason)
	}
	return classify("publish", driver.KindTransient, amqp.ErrClosed)
}
