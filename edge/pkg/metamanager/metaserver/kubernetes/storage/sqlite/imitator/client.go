package imitator

import (
	"context"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage/etcd3"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/edge/pkg/common/dbm"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
)

// DefaultV2Client is the only one client. Because of v2Client
// maintainers the revision and message cache(todo), so we do not see
// there are multi-clients.
var DefaultV2Client = newV2Client()
var Versioner = etcd3.Versioner

type Client interface {
	// This set of functions is for metamanager
	// Inject the msg to the backend storage
	Inject(msg model.Message)
	InsertOrUpdateObj(ctx context.Context, obj runtime.Object) error
	// DeleteObj deletes by object key without checking the stored UID.
	DeleteObj(ctx context.Context, obj runtime.Object) error
	// DeletePodByUID requires a DNS1123 label namespace, a DNS1123 subdomain name and a nonempty UID.
	// A nonempty pod.ResourceVersion selects cloud deletion (Deleted even if no record exists).
	// An empty RV selects local cleanup (410 only after removing a matching record, never Deleted).
	// UID mismatches produce no event, and neither path advances revision.
	DeletePodByUID(ctx context.Context, pod corev1.Pod) error

	GetRevision() uint64
	SetRevision(version interface{})

	// This set of functions for upper storage
	List(ctx context.Context, key string) (Resp, error)
	Get(ctx context.Context, key string) (Resp, error)
	// ListAndWatch reads the snapshot and registers the hook atomically with respect to local Pod cleanup.
	// Errors returned here indicate setup failure; after registration, failures arrive as watch.Error events.
	// Overflow of the hook queue (min(100 + snapshot rows, 8192) live events, excluding downstream buffers) requires a relist (410).
	ListAndWatch(ctx context.Context, key string) (Resp, <-chan watch.Event, error)
}

type Resp struct {
	//TODO: change to []*MetaV2
	Kvs *[]v2.MetaV2
	// synonymous with resource version
	Revision uint64
}

func newV2Client() Client {
	return &imitator{
		lock:      sync.RWMutex{},
		versioner: Versioner,
		codec:     unstructured.UnstructuredJSONScheme,
	}
}

// StorageInit must be called before using imitator storage (run metaserver or metamanager)
func StorageInit() {
	m := new(v2.MetaV2)
	// get the most recent record as the init resource version
	_, err := dbm.DBAccess.QueryTable(v2.NewMetaTableName).OrderBy("-" + v2.RV).Limit(1).All(m)
	utilruntime.Must(err)
	DefaultV2Client.SetRevision(m.ResourceVersion)
}
