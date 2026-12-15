// Package faults is the fault-injection switchboard for the seeded-bug benchmark
// (scripts/experiments/e3_fault_matrix.sh). Each fault is a realistic bug compiled in only
// when its build tag is set, e.g. `go build -tags fault_fee_float32`. Normal builds register
// nothing, so On always returns false and the faulty branches are dead code.
//
// The catalog, with the layer each fault is expected to be caught by, is in Catalog.
package faults

var active = map[string]bool{}

func register(name string) { active[name] = true }

// On reports whether the named fault is compiled into this binary.
func On(name string) bool { return active[name] }

// Active lists the compiled-in faults (logged at start-up so a faulty build is obvious).
func Active() []string {
	out := make([]string, 0, len(active))
	for k := range active {
		out = append(out, k)
	}
	return out
}

// Fault describes one seeded bug.
type Fault struct {
	Name     string
	Story    string // how a reasonable engineer could have written it
	Expected string // the layer we expect to catch it
}

// Catalog is the benchmark's list of seeded bugs.
var Catalog = []Fault{
	{"fee_float32", "large-ticket pricing path computes the fee from a float32 rate", "canary: I3"},
	{"idem_per_instance", "idempotency keys namespaced per API pod to reduce index contention", "canary: I4"},
	{"n_plus_one", "status lookup re-reads the merchant's recent payments one query at a time", "canary: latency"},
	{"aml_missing_table", "new AML check for charges over Rs 4,000 queries a table whose migration did not ship", "canary: 5xx"},
	{"outbox_after_commit", "outbox row written in a second transaction after the commit, to shorten the main one", "missed without a crash (nemesis: I7)"},
	{"fee_truncate", "fee rounding changed from half-up to truncation", "integration tests"},
	{"projector_no_dedupe", "projector adds to the balance even when the event was already processed", "integration tests"},
	{"sign_flip", "merchant posting written with the wrong sign", "integration tests (DB trigger)"},
	{"key_reuse_unchecked", "replay path skips the request-hash comparison", "integration tests"},
	{"decline_posts_ledger", "declined charges still write a journal entry", "integration tests"},
	{"replay_reposts_entry", "replays re-post the journal entry to self-heal missing ones", "integration tests"},
	{"capture_drops_dust", "a partial capture skips releasing a remainder under Rs 1 to avoid dust postings; the paise stay in clearing", "integration tests (canary: I8 without that test)"},
}
