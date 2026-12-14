package sqlite

import (
	"context"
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
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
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
	}).Times(4)
	query.EXPECT().Delete().DoAndReturn(func() (int64, error) {
		records = nil
		return 1, nil
	})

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

	resp, fresh, err := client.ListAndWatch(ctx, key)
	if err != nil || len(*resp.Kvs) != 0 {
		t.Fatalf("expected a fresh empty snapshot, got %+v, err=%v", resp, err)
	}
	// Read concurrently: a regression notifying the new hook must not block cleanup.
	deleted := make(chan error, 1)
	go func() { deleted <- client.DeletePodByUID(ctx, pod) }()
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatal(err)
		}
	case event := <-fresh:
		<-deleted
		t.Fatalf("repeated cleanup invalidated a fresh watch: %#v", event)
	case <-ctx.Done():
		t.Fatal("repeated cleanup blocked")
	}
}

func TestPodWatchInvalidationMatchesScope(t *testing.T) {
	const key = "/core/v1/pods/default/pod"
	for _, test := range []struct {
		key     string
		expires bool
	}{
		{key, true},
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
