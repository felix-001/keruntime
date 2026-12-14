package watchhook

import (
	"context"
	"reflect"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

func TestTriggerConcurrentWithHookLifecycle(t *testing.T) {
	const iterations = 200
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < iterations; i++ {
			ctx, cancel := context.WithCancel(context.Background())
			receiver, events := NewContextChanReceiver(ctx, "/core/v1/pods/default/pod", 4)
			hook, err := NewWatchHook("/core/v1/pods/default/pod", 0, receiver)
			if err != nil {
				cancel()
				t.Errorf("NewWatchHook: %v", err)
				return
			}
			hook.Stop()
			cancel()
			close(events)
		}
	}()

	object := podObject("uid", "300")
	for i := 0; i < iterations; i++ {
		TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: object})
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("hook lifecycle did not complete")
	}
}

func TestSlowWatchExpiresWithoutBlockingOtherHooks(t *testing.T) {
	const key = "/core/v1/pods/default/pod"
	receiver, slowEvents := NewContextChanReceiver(context.Background(), key, 3)
	slow, err := NewWatchHook(key, 0, receiver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(slow.Stop)
	healthyEvents := make(chan watch.Event, 16)
	healthy, err := NewWatchHook(key, 0, NewChanReceiver(healthyEvents))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(healthy.Stop)
	events := []watch.Event{
		{Type: watch.Added, Object: podObject("uid", "300")},
		{Type: watch.Modified, Object: podObject("uid", "301")},
		{Type: watch.Modified, Object: podObject("uid", "302")},
		{Type: watch.Modified, Object: podObject("uid", "303")},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, event := range events {
			Trigger(event)
		}
		PreparePodWatchInvalidation(key)()
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow watch blocked dispatch")
	}
	// Three live events plus one reserved slot for the terminal error.
	if cap(slowEvents) != 4 || len(slowEvents) != 4 || len(healthyEvents) != 5 {
		t.Fatalf("unexpected queues: slow len=%d cap=%d, healthy len=%d", len(slowEvents), cap(slowEvents), len(healthyEvents))
	}
	for i, want := range events {
		if !reflect.DeepEqual(<-healthyEvents, want) || (i < 3 && !reflect.DeepEqual(<-slowEvents, want)) {
			t.Fatalf("missing or out-of-order event %d", i)
		}
	}
	if event := <-slowEvents; event.Type != watch.Error || !apierrors.IsResourceExpired(apierrors.FromObject(event.Object)) {
		t.Fatalf("expected queue overflow to expire watch, got %#v", event)
	}
}

func namedPodObject(name, uid, resourceVersion string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]interface{}{
			"name":            name,
			"namespace":       "default",
			"uid":             uid,
			"resourceVersion": resourceVersion,
		},
	}}
}

func podObject(uid, resourceVersion string) *unstructured.Unstructured {
	return namedPodObject("pod", uid, resourceVersion)
}

func TestTriggerPodDeletionMultiPodWatchTracksUIDPerKey(t *testing.T) {
	events := make(chan watch.Event, 8)
	hook, err := NewWatchHook("/core/v1/pods/default", 100, NewChanReceiver(events))
	if err != nil {
		t.Fatal(err)
	}
	defer hook.Stop()

	Trigger(watch.Event{Type: watch.Added, Object: namedPodObject("pod-a", "uid-a", "200")})
	Trigger(watch.Event{Type: watch.Added, Object: namedPodObject("pod-b", "uid-b", "201")})
	for i := 0; i < 2; i++ {
		select {
		case <-events:
		case <-time.After(time.Second):
			t.Fatal("missing Added event")
		}
	}

	// Empty-RV deletion for pod-a must still match even though pod-b was observed afterwards.
	TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: namedPodObject("pod-a", "uid-a", "")})
	select {
	case event := <-events:
		if event.Type != watch.Deleted || event.Object.(*unstructured.Unstructured).GetName() != "pod-a" {
			t.Fatalf("unexpected deletion event: %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("pod-a deletion was not delivered on multi-pod watcher")
	}

	// Stale UID deletion for pod-b must be blocked even with a higher RV.
	TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: namedPodObject("pod-b", "uid-b-old", "500")})
	select {
	case event := <-events:
		t.Fatalf("stale UID deletion for pod-b was delivered: %#v", event)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestTriggerPodDeletionHonorsResourceVersion(t *testing.T) {
	events := make(chan watch.Event, 4)
	hook, err := NewWatchHook("/core/v1/pods/default/pod", 200, NewChanReceiver(events))
	if err != nil {
		t.Fatal(err)
	}
	defer hook.Stop()

	Trigger(watch.Event{Type: watch.Added, Object: podObject("new", "300")})
	select {
	case <-events:
	case <-time.After(time.Second):
		t.Fatal("watcher did not observe the current Pod")
	}

	TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: podObject("new", "100")})
	select {
	case event := <-events:
		t.Fatalf("stale deletion was delivered: %#v", event)
	case <-time.After(20 * time.Millisecond):
	}

	TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: podObject("new", "300")})
	select {
	case event := <-events:
		if event.Type != watch.Deleted || event.Object.(*unstructured.Unstructured).GetUID() != "new" {
			t.Fatalf("unexpected deletion event: %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("current deletion was not delivered")
	}
}

func TestTriggerPodDeletionWithoutResourceVersionRequiresObservedUID(t *testing.T) {
	events := make(chan watch.Event, 1)
	hook, err := NewWatchHook("/core/v1/pods/default/pod", 0, NewChanReceiver(events))
	if err != nil {
		t.Fatal(err)
	}
	defer hook.Stop()

	TriggerPodDeletion(watch.Event{Type: watch.Deleted, Object: podObject("unknown", "")})
	select {
	case event := <-events:
		t.Fatalf("unobserved deletion was delivered: %#v", event)
	case <-time.After(20 * time.Millisecond):
	}
}
