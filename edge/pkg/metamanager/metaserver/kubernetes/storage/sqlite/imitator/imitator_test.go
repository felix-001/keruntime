package imitator

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/kubeedge/kubeedge/edge/mocks/beego"
	"github.com/kubeedge/kubeedge/edge/pkg/common/dbm"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
)

func TestDeletePodByUID(t *testing.T) {
	const key = "/core/v1/pods/default/pod"
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod", UID: "old", ResourceVersion: "20"}}
	for _, test := range []struct {
		name  string
		retry bool
	}{{"no stored record", false}, {"UID replaced before retry", true}} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ormer := beego.NewMockOrmer(ctrl)
			previousDB := dbm.DBAccess
			dbm.DBAccess = ormer
			t.Cleanup(func() { dbm.DBAccess = previousDB })
			query := beego.NewMockQuerySeter(ctrl)
			ormer.EXPECT().QueryTable(v2.NewMetaTableName).Return(query).AnyTimes()
			query.EXPECT().Filter("key", key).Return(query).AnyTimes()
			if test.retry {
				const old = `{"metadata":{"uid":"old"}}`
				gomock.InOrder(
					query.EXPECT().All(gomock.Any()).SetArg(0, []v2.MetaV2{{Value: old}}).Return(int64(1), nil),
					query.EXPECT().Filter("value", old).Return(query),
					query.EXPECT().Delete().Return(int64(0), nil),
					query.EXPECT().All(gomock.Any()).SetArg(0, []v2.MetaV2{{Value: `{"metadata":{"uid":"new"}}`}}).Return(int64(1), nil),
				)
			} else {
				query.EXPECT().All(gomock.Any()).Return(int64(0), nil)
			}
			events := make(chan watch.Event, 4)
			hook, err := watchhook.NewWatchHook(key, 0, watchhook.NewChanReceiver(events))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(hook.Stop)
			if err := newV2Client().DeletePodByUID(context.Background(), pod); err != nil {
				t.Fatal(err)
			}
			if !test.retry {
				if len(events) != 1 {
					t.Fatalf("got %d events, want one synthetic Deleted", len(events))
				}
				event := <-events
				object, ok := event.Object.(*unstructured.Unstructured)
				if event.Type != watch.Deleted || !ok || object.GetUID() != pod.UID || object.GetResourceVersion() != pod.ResourceVersion {
					t.Fatalf("unexpected synthetic deletion: %#v", event)
				}
			} else if len(events) != 0 {
				t.Fatalf("unexpected events after UID replacement: %d", len(events))
			}
		})
	}
}

func TestWatchQueueSize(t *testing.T) {
	for _, test := range []struct{ rows, want int }{{0, 100}, {8091, 8191}, {8092, 8192}, {8093, 8192}} {
		if got := watchQueueSize(test.rows); got != test.want {
			t.Errorf("watchQueueSize(%d) = %d, want %d", test.rows, got, test.want)
		}
	}
}
