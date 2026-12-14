package watchhook

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"
)

type Receiver interface {
	Receive(event watch.Event) error
}
type ChanReceiver struct {
	ch chan<- watch.Event
}

func (hc *ChanReceiver) Receive(event watch.Event) error {
	hc.ch <- event
	return nil
}

// NewChanReceiver sends synchronously, without a buffer or cancellation of its own.
func NewChanReceiver(ch chan<- watch.Event) *ChanReceiver {
	return &ChanReceiver{ch: ch}
}

type contextChanReceiver struct {
	key     string
	ctx     context.Context
	ch      chan watch.Event
	expired bool
}

// NewContextChanReceiver owns a bounded queue and reserves one slot for a terminal error.
// The hook serializes Receive calls and must be stopped before the queue is closed.
func NewContextChanReceiver(ctx context.Context, key string, queueSize int) (Receiver, chan watch.Event) {
	ch := make(chan watch.Event, queueSize+1)
	return &contextChanReceiver{key: key, ctx: ctx, ch: ch}, ch
}

func (receiver *contextChanReceiver) Receive(event watch.Event) error {
	if receiver.expired || receiver.ctx.Err() != nil {
		return nil
	}
	if depth := len(receiver.ch); event.Type != watch.Error && depth == cap(receiver.ch)-1 {
		klog.V(2).Infof("watch queue full: key=%q depth=%d; expiring watch", receiver.key, depth)
		status := apierrors.NewResourceExpired("watch queue full; relist required").Status()
		event = watch.Event{Type: watch.Error, Object: &status}
	}
	receiver.expired = event.Type == watch.Error
	receiver.ch <- event
	return nil
}
