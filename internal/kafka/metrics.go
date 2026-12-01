package kafka

import "github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"

// Instrument registers the consumer metrics in reg and sets opts' hooks to
// record them.
func Instrument(reg *metrics.Registry, opts *ConsumerOptions) {
	retries := reg.Counter("kafka_handler_retries_total", "Transient handler failures, retried in place, by topic.", "topic")
	dead := reg.Counter("kafka_dead_letters_total", "Records sent to a dead-letter topic, by original topic.", "topic")
	opts.OnRetry = func(topic string) { retries.Inc(topic) }
	opts.OnDeadLetter = func(topic string) { dead.Inc(topic) }
}
