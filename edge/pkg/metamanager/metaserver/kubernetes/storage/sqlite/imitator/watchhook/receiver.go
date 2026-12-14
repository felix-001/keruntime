package watchhook

import (
	"context"

	"k8s.io/apimachinery/pkg/watch"
)

type Receiver interface {
	Receive(event watch.Event) error
}
type ChanReceiver struct {
	ch   chan<- watch.Event
	done <-chan struct{}
}

func (hc *ChanReceiver) Receive(event watch.Event) error {
	select {
	case <-hc.done:
	case hc.ch <- event:
	}
	return nil
}

func NewChanReceiver(ch chan<- watch.Event) *ChanReceiver {
	return &ChanReceiver{ch: ch}
}

func NewContextChanReceiver(ctx context.Context, ch chan<- watch.Event) *ChanReceiver {
	return &ChanReceiver{ch: ch, done: ctx.Done()}
}
