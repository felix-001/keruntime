package monitor

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestPushCollectorLifecycle(t *testing.T) {
	collector := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "keruntime_test",
		Name:      "push_collector",
		Help:      "test collector",
	})
	if err := RegisterPushCollector(collector); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { UnregisterPushCollector(collector) })

	found := false
	for _, registered := range registeredPushCollectors() {
		if registered == collector {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("collector missing from Pushgateway registry")
	}
	if !UnregisterPushCollector(collector) {
		t.Fatal("collector was not unregistered")
	}
	for _, registered := range registeredPushCollectors() {
		if registered == collector {
			t.Fatal("collector remains in Pushgateway registry")
		}
	}
}
