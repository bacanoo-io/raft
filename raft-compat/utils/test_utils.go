// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package utils

import (
	"github.com/hashicorp/raft"
	raftprevious "github.com/hashicorp/raft-previous-version"
	"github.com/hashicorp/raft/compat/testcluster"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

// limit is the longest time that anything here may take. It only ends a test that hangs, so
// it is far above what a busy computer needs.
const limit = time.Minute

// WaitUntil waits for a condition.
func WaitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	require.Eventually(t, done, limit, 10*time.Millisecond, what)
}

// WaitForNewLeader waits until a server of the cluster is the leader and knows it. It is
// another one than oldLeader.
func WaitForNewLeader(t *testing.T, oldLeader string, c testcluster.RaftCluster) {
	t.Helper()
	WaitUntil(t, "no new leader", func() bool {
		leader := c.GetLeader()
		if leader == nil || leader.GetLocalID() == oldLeader {
			return false
		}
		switch r := leader.GetRaft().(type) {
		case *raft.Raft:
			return r.State() == raft.Leader
		case *raftprevious.Raft:
			return r.State() == raftprevious.Leader
		}
		return false
	})
}

// WaitForNode waits until a server has applied all entries that the leader has now. Then the
// next server can leave, and the leader still has enough others.
func WaitForNode(t *testing.T, leader, node testcluster.RaftNode) {
	t.Helper()
	type server interface {
		LastIndex() uint64
		AppliedIndex() uint64
	}
	last := leader.GetRaft().(server).LastIndex()
	WaitUntil(t, "the new server does not follow", func() bool {
		return node.GetRaft().(server).AppliedIndex() >= last
	})
}

// WaitForLogs waits until a server has applied this number of client entries.
func WaitForLogs(t *testing.T, node testcluster.RaftNode, count int) {
	t.Helper()
	WaitUntil(t, "the server does not have all entries", func() bool { return node.NumLogs() >= count })
	require.Equal(t, count, node.NumLogs())
}

type future interface {
	Error() error
}

// WaitFuture waits until an operation has ended well.
func WaitFuture(t *testing.T, f future) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(limit):
		t.Fatalf("the operation %T has not ended", f)
	}
}
