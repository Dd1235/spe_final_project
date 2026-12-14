//go:build fault_outbox_after_commit

package faults

func init() { register("outbox_after_commit") }
