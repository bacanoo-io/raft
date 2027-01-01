// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

//go:build batchtest

package raft

// ApplyBatch notes each entry as Apply does. Without it the method of MockFSM
// takes the entries, and nothing compares them.
func (f *agreedFSM) ApplyBatch(logs []*Log) []any {
	ret := make([]any, len(logs))
	for i, l := range logs {
		if l.Type == LogCommand {
			ret[i] = f.Apply(l)
		}
	}
	return ret
}
