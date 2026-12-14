package sqlite

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"

	"github.com/kubeedge/kubeedge/edge/mocks/beego"
	"github.com/kubeedge/kubeedge/edge/pkg/common/dbm"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
)

func TestWatchLocalPodCleanup(t *testing.T) {
	const key = "/core/v1/pods/default/pod"
	ctrl := gomock.NewController(t)
	previousDB := dbm.DBAccess
	t.Cleanup(func() { dbm.DBAccess = previousDB })
	ormer := beego.NewMockOrmer(ctrl)
	query := beego.NewMockQuerySeter(ctrl)
	dbm.DBAccess = ormer
	ormer.EXPECT().QueryTable(v2.NewMetaTableName).Return(query).AnyTimes()
	query.EXPECT().Filter(gomock.Any(), gomock.Any()).Return(query).AnyTimes()
	records := []v2.MetaV2{{Key: key, ResourceVersion: 150, Value: `{"apiVersion":"v1","kind":"Pod","metadata":{"namespace":"default","name":"pod","uid":"old","resourceVersion":"150"}}`}}
	query.EXPECT().All(gomock.Any()).DoAndReturn(func(target interface{}, _ ...string) (int64, error) {
		*target.(*[]v2.MetaV2) = records
		return int64(len(records)), nil
	}).AnyTimes()
	query.EXPECT().Delete().DoAndReturn(func() (int64, error) {
		records = nil
		return 1, nil
	}).Times(1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := imitator.DefaultV2Client
	storeWatch := newWatcher(client, unstructured.UnstructuredJSONScheme)
	stream, err := storeWatch.Watch(ctx, key, 0, false, storage.Everything)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Stop()
	read := func(events <-chan watch.Event) (watch.Event, bool) {
		t.Helper()
		select {
		case event, ok := <-events:
			return event, ok
		case <-ctx.Done():
			t.Fatal("timed out waiting for watch")
			return watch.Event{}, false
		}
	}
	if event, ok := read(stream.ResultChan()); !ok || event.Type != watch.Added {
		t.Fatalf("expected initial Added event, got %#v (open=%t)", event, ok)
	}
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod", UID: "old"}}
	if err := client.DeletePodByUID(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if event, ok := read(stream.ResultChan()); !ok || event.Type != watch.Error || !apierrors.IsResourceExpired(apierrors.FromObject(event.Object)) {
		t.Fatalf("expected ResourceExpired, got %#v (open=%t)", event, ok)
	}
	if event, ok := read(stream.ResultChan()); ok {
		t.Fatalf("expected closed watch, got %#v", event)
	}

	freshCtx, stopFresh := context.WithCancel(ctx)
	defer stopFresh()
	resp, fresh, err := client.ListAndWatch(freshCtx, key)
	if err == nil {
		// Run before the parent's deferred cancel so its deadline bounds the drain.
		defer func() {
			stopFresh()
			// Drain until the cancellation goroutine unregisters the hook and closes fresh.
			for {
				select {
				case event, open := <-fresh:
					if !open {
						return
					}
					t.Errorf("unexpected event while stopping fresh watch: %#v", event)
				case <-ctx.Done():
					t.Errorf("timed out waiting for fresh watch shutdown: %v", ctx.Err())
					return
				}
			}
		}()
	}
	if err != nil || len(*resp.Kvs) != 0 {
		t.Fatalf("expected a fresh empty snapshot, got %+v, err=%v", resp, err)
	}
	if err := client.DeletePodByUID(ctx, pod); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-fresh:
		t.Fatalf("repeated cleanup invalidated a fresh watch: %#v", event)
	default:
	}
}

func TestDeletePodValidatesKeyBeforeStorage(t *testing.T) {
	previousDB := dbm.DBAccess
	t.Cleanup(func() { dbm.DBAccess = previousDB })
	ctrl := gomock.NewController(t)
	ormer := beego.NewMockOrmer(ctrl)
	dbm.DBAccess = ormer
	const missing = "pod delete requires namespace, name and metadata.uid"
	for _, test := range []struct {
		meta   metav1.ObjectMeta
		prefix string
	}{
		{metav1.ObjectMeta{Name: "pod", UID: "uid"}, missing},
		{metav1.ObjectMeta{Namespace: "default", UID: "uid"}, missing},
		{metav1.ObjectMeta{Namespace: "default", Name: "pod"}, missing},
		{metav1.ObjectMeta{Namespace: "bad.namespace", Name: "pod", UID: "uid"}, "invalid pod delete namespace"},
		{metav1.ObjectMeta{Namespace: "default", Name: "bad_name", UID: "uid"}, "invalid pod delete name"},
	} {
		err := imitator.DefaultV2Client.DeletePodByUID(context.Background(), corev1.Pod{ObjectMeta: test.meta})
		if err == nil || !strings.HasPrefix(err.Error(), test.prefix) {
			t.Errorf("delete %q/%q UID %q: got %v, want prefix %q", test.meta.Namespace, test.meta.Name, test.meta.UID, err, test.prefix)
		}
	}
	query := beego.NewMockQuerySeter(ctrl)
	ormer.EXPECT().QueryTable(v2.NewMetaTableName).Return(query)
	query.EXPECT().Filter("key", "/core/v1/pods/default/pod.with.dots").Return(query)
	query.EXPECT().All(gomock.Any()).Return(int64(0), nil)
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod.with.dots", UID: "uid"}}
	if err := imitator.DefaultV2Client.DeletePodByUID(context.Background(), pod); err != nil {
		t.Fatalf("valid pod subdomain: %v", err)
	}
}

func TestPodWatchInvalidationMatchesScope(t *testing.T) {
	const key = "/core/v1/pods/default/pod"
	for _, test := range []struct {
		key     string
		expires bool
	}{
		{key, true},
		{"/", true}, // An empty parsed GVR currently matches all invalidations, including unrelated ones.
		{"/core/v1/pods", true},
		{"/core/v1/configmaps", false},
		{"/core/v1/pods/default", true},
		{"/core/v1/configmaps/default/pod", false},
		{"/core/v1/pods/other/pod", false},
		{"/core/v1/pods/default/other", false},
	} {
		t.Run(test.key, func(t *testing.T) {
			events := make(chan watch.Event, 1)
			hook, err := watchhook.NewWatchHook(test.key, 200, watchhook.NewChanReceiver(events))
			if err != nil {
				t.Fatal(err)
			}
			defer hook.Stop()
			watchhook.PreparePodWatchInvalidation(key)()
			select {
			case event := <-events:
				if !test.expires || event.Type != watch.Error || !apierrors.IsResourceExpired(apierrors.FromObject(event.Object)) {
					t.Fatalf("unexpected event: %#v", event)
				}
			default:
				if test.expires {
					t.Fatal("expected matching watch to expire")
				}
			}
		})
	}
}
