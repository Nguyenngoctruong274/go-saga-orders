// Package e2e holds the end-to-end tests of the whole system: ordersd's
// store, relay and orchestrator, inventoryd and paymentd, each on its own
// PostgreSQL schema, talking over an in-memory Kafka. It has no code of
// its own.
package e2e
