package participant

import (
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/saga"
)

type runtimeMetrics struct {
	messages   *metrics.Counter
	duplicates *metrics.Counter
	faults     *metrics.Counter
}

// Instrument registers the runtime's metrics in reg.
func (r *Runtime) Instrument(reg *metrics.Registry) {
	r.metrics = &runtimeMetrics{
		messages: reg.Counter("participant_messages_total",
			"Commands (or events reacted to) handled for the first time, by type and outcome.", "type", "outcome"),
		duplicates: reg.Counter("participant_duplicates_total",
			"Redelivered messages answered from the inbox without running the handler, by type.", "type"),
		faults: reg.Counter("participant_injected_faults_total", "Faults injected by SAGA_FAULT_*, by kind.", "kind"),
	}
}

// The methods record nothing on a runtime that was not instrumented.

func (m *runtimeMetrics) handled(typ string, o saga.Outcome) {
	if m != nil {
		m.messages.Inc(typ, string(o))
	}
}

func (m *runtimeMetrics) duplicate(typ string) {
	if m != nil {
		m.duplicates.Inc(typ)
	}
}

func (m *runtimeMetrics) fault(kind string) {
	if m != nil {
		m.faults.Inc(kind)
	}
}
