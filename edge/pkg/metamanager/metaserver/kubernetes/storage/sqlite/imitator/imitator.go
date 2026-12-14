package imitator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/klog/v2"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/edge/pkg/common/dbm"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// imitator is a storage based on metav2 that imitate the behavior of etcd
type imitator struct {
	lock sync.RWMutex
	// The Revision is the current revision of client
	// It is set when client inits or a bigger resourceversion obj was saved into meta_v2
	revision uint64
	// to parse obj resource version from string to int64
	versioner storage.Versioner
	// to co/decoder obj
	codec runtime.Codec
}

// Inject transform the message to watch.event, save internal obj/objs to table meta_v2
// and trigger the corresponding hook to serve watch
func (s *imitator) Inject(msg model.Message) {
	for _, e := range s.Event(&msg) {
		// save to meta_v2
		var err error
		switch e.Type {
		case watch.Added, watch.Modified:
			err = s.InsertOrUpdateObj(context.TODO(), e.Object)
		case watch.Deleted:
			err = s.DeleteObj(context.TODO(), e.Object)
		}
		if err != nil {
			key := metaserver.KeyFunc(e.Object)
			klog.Errorf("failed to serve event {type:%v,key:%v}", e.Type, key)
			continue
		}
		// TODO: move Trigger inside InsertOrUpdateObj and DeleteObj
		watchhook.Trigger(e)
	}
}

// TODO: filter out insert or update req that the obj's rev is smaller than the stored
func (s *imitator) InsertOrUpdateObj(ctx context.Context, obj runtime.Object) error {
	key, err := metaserver.KeyFuncObj(obj)
	if err != nil {
		return err
	}
	gvr, ns, name := metaserver.ParseKey(key)
	unstr, isUnstr := obj.(*unstructured.Unstructured)
	if !isUnstr {
		return fmt.Errorf("obj is not unstructured type")
	}
	buf := bytes.NewBuffer(nil)
	err = s.codec.Encode(unstr, buf)
	if err != nil {
		return err
	}
	objRv, err := s.versioner.ObjectResourceVersion(obj)
	m := v2.MetaV2{
		Key:                  key,
		GroupVersionResource: gvr.String(),
		Namespace:            ns,
		Name:                 name,
		ResourceVersion:      objRv,
		Value:                buf.String(),
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	_, err = dbm.DBAccess.Raw("INSERT OR REPLACE INTO meta_v2 (key, groupversionresource, namespace,name,resourceversion,value) VALUES (?,?,?,?,?,?)", m.Key, m.GroupVersionResource, m.Namespace, m.Name, m.ResourceVersion, m.Value).Exec()
	var maxRetryTimes = 3
	for i := 1; err != nil; i++ {
		klog.Errorf("failed to access database:%v", err)
		if i == maxRetryTimes {
			return fmt.Errorf("failed to access database after %v times try", i)
		}
		_, err = dbm.DBAccess.Raw("INSERT OR REPLACE INTO meta_v2 (key, groupversionresource, namespace,name,resourceversion,value) VALUES (?,?,?,?,?,?)", m.Key, m.GroupVersionResource, m.Namespace, m.Name, m.ResourceVersion, m.Value).Exec()
	}
	if objRv > s.GetRevision() {
		s.SetRevision(objRv)
	}
	klog.V(4).Infof("[metaserver]successfully insert or update obj:%v", key)
	return nil
}
func (s *imitator) Delete(ctx context.Context, key string) error {
	m := v2.MetaV2{
		Key: key,
	}
	s.lock.Lock()
	_, err := dbm.DBAccess.Delete(&m)
	if err != nil {
		klog.Errorf("[imitator] delete error: %v", err)
	}
	s.lock.Unlock()
	return nil
}
func (s *imitator) DeleteObj(ctx context.Context, obj runtime.Object) error {
	key, err := metaserver.KeyFuncObj(obj)
	if err != nil {
		return err
	}
	err = s.Delete(context.TODO(), key)
	return err
}

const maxDeletePodByUIDRetries = 3

// DeletePodByUID implements Client.DeletePodByUID, including its validation and revision guarantees.
func (s *imitator) DeletePodByUID(ctx context.Context, pod corev1.Pod) error {
	if pod.Namespace == "" || pod.Name == "" || pod.UID == "" {
		return fmt.Errorf("pod delete requires namespace, name and metadata.uid")
	}
	if errs := validation.IsDNS1123Label(pod.Namespace); len(errs) != 0 {
		return fmt.Errorf("invalid pod delete namespace %q: %s", pod.Namespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsDNS1123Subdomain(pod.Name); len(errs) != 0 {
		return fmt.Errorf("invalid pod delete name %q: %s", pod.Name, strings.Join(errs, "; "))
	}
	key := fmt.Sprintf("/core/v1/pods/%s/%s", pod.Namespace, pod.Name)
	var events []watch.Event
	var invalidate func()

	if err := func() error {
		s.lock.Lock()
		defer s.lock.Unlock()
	retry:
		for attempt := 0; attempt < maxDeletePodByUIDRetries; attempt++ {
			events = events[:0]
			eventSent := false
			var records []v2.MetaV2
			if _, err := dbm.DBAccess.QueryTable(v2.NewMetaTableName).Filter("key", key).All(&records); err != nil {
				return err
			}
			hasRecords := len(records) > 0
			for _, record := range records {
				var stored corev1.Pod
				if err := json.Unmarshal([]byte(record.Value), &stored); err != nil {
					return err
				}
				if stored.UID != pod.UID {
					continue
				}
				deleted, err := dbm.DBAccess.QueryTable(v2.NewMetaTableName).Filter("key", key).Filter("value", record.Value).Delete()
				if err != nil {
					return err
				}
				if deleted == 0 {
					continue retry
				}
				eventSent = true
				if pod.ResourceVersion == "" {
					continue
				}
				object := &unstructured.Unstructured{}
				if err := json.Unmarshal([]byte(record.Value), &object.Object); err != nil {
					return err
				}
				if object.GetAPIVersion() == "" {
					object.SetAPIVersion("v1")
				}
				if object.GetKind() == "" {
					object.SetKind("Pod")
				}
				object.SetResourceVersion(pod.ResourceVersion)
				events = append(events, watch.Event{Type: watch.Deleted, Object: object})
			}
			if pod.ResourceVersion == "" {
				if eventSent {
					invalidate = watchhook.PreparePodWatchInvalidation(key)
				}
				return nil
			}
			if !eventSent && !hasRecords {
				podCopy := pod
				podCopy.APIVersion = "v1"
				podCopy.Kind = "Pod"
				data, err := json.Marshal(&podCopy)
				if err != nil {
					return err
				}
				object := &unstructured.Unstructured{}
				if err := json.Unmarshal(data, &object.Object); err != nil {
					return err
				}
				events = append(events, watch.Event{Type: watch.Deleted, Object: object})
			}
			return nil
		}
		return fmt.Errorf("failed to delete pod %s from meta_v2 after %d retries", key, maxDeletePodByUIDRetries)
	}(); err != nil {
		return err
	}

	if invalidate != nil {
		invalidate()
	}
	for _, event := range events {
		watchhook.TriggerPodDeletion(event)
	}
	return nil
}
func (s *imitator) Get(ctx context.Context, key string) (Resp, error) {
	var resp Resp
	s.lock.RLock()
	results, err := v2.RawMetaByGVRNN(metaserver.ParseKey(key))
	resp.Revision = s.revision
	s.lock.RUnlock()
	if err != nil {
		return Resp{}, err
	}
	switch {
	case len(*results) == 1:
		resp.Kvs = results
		return resp, nil
	default:
		return Resp{}, fmt.Errorf("the server could not find the requested resource")
	}
}
func (s *imitator) List(ctx context.Context, key string) (Resp, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.listLocked(key)
}

func (s *imitator) listLocked(key string) (Resp, error) {
	gvr, ns, name := metaserver.ParseKey(key)
	//if name != NullName {
	//	return Resp{}, fmt.Errorf("dao client list must not have resource name")
	//}
	klog.Infof("list gvr=%q namespace=%q name=%q", gvr.String(), ns, name)
	var resp Resp
	results, err := v2.RawMetaByGVRNN(gvr, ns, name)
	resp.Revision = s.revision
	if err != nil {
		return Resp{}, err
	}
	resp.Kvs = results
	return resp, nil
}

func (s *imitator) ListAndWatch(ctx context.Context, key string) (Resp, <-chan watch.Event, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()
	resp, err := s.listLocked(key)
	if err != nil {
		return Resp{}, nil, err
	}
	events, err := s.watchLocked(ctx, key, resp.Revision, watchQueueSize(len(*resp.Kvs)))
	if err != nil {
		return Resp{}, nil, err
	}
	return resp, events, nil
}

// watchQueueSize bounds the live backlog at min(100 + rows, 8192); overflow expires
// the watch during either snapshot delivery or steady-state consumption.
func watchQueueSize(rows int) int {
	// Keep base headroom at least as large as either SQLite watcher buffer (incomingBufSize, outgoingBufSize).
	const baseQueueSize = 100
	const maxQueueSize = 8192
	if rows >= maxQueueSize-baseQueueSize {
		return maxQueueSize
	}
	return baseQueueSize + rows
}

func (s *imitator) GetRevision() uint64 {
	return s.revision
}

func (s *imitator) SetRevision(version interface{}) {
	switch v := version.(type) {
	case int64:
		s.revision = uint64(v)
	case uint64:
		s.revision = v
	case string:
		rv, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			klog.Error(err)
			return
		}
		s.revision = rv
	default:
		klog.Error("unsupported type when parse version")
	}
}

// watchLocked requires the caller to retain s.lock from listLocked through registration:
// otherwise a new hook can miss the invalidation for a Pod still in its snapshot,
// leaving the client with a deleted Pod until its next list.
func (s *imitator) watchLocked(ctx context.Context, key string, rev uint64, queueSize int) (<-chan watch.Event, error) {
	receiver, wch := watchhook.NewContextChanReceiver(ctx, key, queueSize)
	wh, err := watchhook.NewWatchHook(key, rev, receiver)
	if err != nil {
		return nil, fmt.Errorf("register watch for %s: %w", key, err)
	}

	go func() {
		<-ctx.Done()
		wh.Stop()
		close(wch)
	}()
	return wch, nil
}

// Event transform the message to watch.event
func (s *imitator) Event(msg *model.Message) []watch.Event {
	klog.V(4).Infof("[metaserver] get a message from metamanager: %+v", msg)
	var ret []watch.Event
	_, resType, _ := parseResource(msg.Router.Resource)
	//skip nodestatus, podstatus and node-lease
	if strings.Contains(resType, "status") || (strings.Contains(resType, "lease") && msg.GetSource() == modules.EdgedModuleName) {
		klog.V(4).Infof("skip status or node-lease messages")
		return []watch.Event{}
	}
	var bytes []byte
	var err error
	var body = msg.GetContent()
	// convert body to bytes
	switch body := body.(type) {
	case []byte:
		bytes = body
	default:
		bytes, err = json.Marshal(body)
		if err != nil {
			klog.Errorf("failed to marshal msg content, err: %+v", err)
			return ret
		}
	}
	var op watch.EventType
	switch msg.Router.Operation {
	case model.InsertOperation:
		op = watch.Added
	case model.UpdateOperation:
		op = watch.Modified
	case model.DeleteOperation:
		op = watch.Deleted
	}
	//TODO: support array List like []obj
	obj := new(unstructured.Unstructured)
	err = runtime.DecodeInto(s.codec, bytes, obj)
	if err != nil {
		klog.Errorf("failed to unmarshal message content to unstructured obj: %+v", err)
		return ret
	}
	if obj.IsList() {
		fn := func(object runtime.Object) error {
			event := watch.Event{
				Type:   op,
				Object: object,
			}
			ret = append(ret, event)
			return nil
		}
		err := obj.EachListItem(fn)
		if err != nil {
			klog.Errorf("failed to get ret list, err: %+v", err)
			return ret
		}
	} else {
		ret = append(ret, watch.Event{Type: op, Object: obj})
	}
	return ret
}

// Resource format: <namespace>/<restype>[/resid]
// return <reskey, restype, resid>
func parseResource(resource string) (string, string, string) {
	tokens := strings.Split(resource, constants.ResourceSep)
	resType := ""
	resID := ""
	switch len(tokens) {
	case 2:
		resType = tokens[len(tokens)-1]
	case 3:
		resType = tokens[len(tokens)-2]
		resID = tokens[len(tokens)-1]
	default:
	}
	return resource, resType, resID
}
