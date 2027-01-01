// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// NetworkTransport hands a heartbeat to processHeartbeat in the goroutine of the
// connection. These tests are about what the main goroutine does at the same time.

func (d *followerDisk) SetUint64(key []byte, value uint64) error {
	d.lock.Lock()
	before := d.beforeStable
	d.lock.Unlock()
	if before != nil {
		before(key, value)
	}
	return d.InmemStore.SetUint64(key, value)
}

// set changes what the disk does, while the server uses it.
func (d *followerDisk) set(change func()) {
	d.lock.Lock()
	defer d.lock.Unlock()
	change()
}

func onMainGoroutine() bool {
	stack := make([]byte, 64<<10)
	return bytes.Contains(stack[:runtime.Stack(stack, false)], []byte("(*Raft).run("))
}

// heartbeatAt reports whether a heartbeat stands in the given function.
func heartbeatAt(function string) bool {
	stacks := make([]byte, 4<<20)
	for _, one := range strings.Split(string(stacks[:runtime.Stack(stacks, true)]), "\n\n") {
		if strings.Contains(one, "(*Raft).processHeartbeat(") && strings.Contains(one, function) {
			return true
		}
	}
	return false
}

// heartbeatWaits reports whether a heartbeat waits for the main goroutine.
func heartbeatWaits() bool { return heartbeatAt("[select") }

// heartbeatServer is a server in term 4 that knows no leader. The test plays the two
// others. They give their votes and take all entries.
type heartbeatServer struct {
	*askedFollower
	raft *Raft
}

const heartbeatTerm = 4

// logged gets each line of the log of the server, in the goroutine that writes it.
func newHeartbeatServer(t *testing.T, logged func(line string)) *heartbeatServer {
	t.Helper()
	f := newAskedDisk(t, nil)
	require.NoError(t, f.server.disk.SetUint64(keyCurrentTerm, heartbeatTerm))
	if logged != nil {
		f.server.conf.Logger = hclog.New(&hclog.LoggerOptions{Level: hclog.Debug, Output: writerFunc(func(line []byte) { logged(string(line)) })})
	}
	f.start()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, o := range f.cluster.servers[1:] {
		_, trans := NewInmemTransport(o.addr)
		f.server.trans.Connect(o.addr, trans)
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				case rpc := <-trans.Consumer():
					switch req := rpc.Command.(type) {
					case *AppendEntriesRequest:
						last := req.PrevLogEntry + uint64(len(req.Entries))
						rpc.Respond(&AppendEntriesResponse{Term: req.Term, LastLog: last, Success: true}, nil)
					case *RequestVoteRequest:
						rpc.Respond(&RequestVoteResponse{Term: req.Term, Granted: true}, nil)
					default:
						rpc.Respond(nil, errors.New("not asked here"))
					}
				}
			}
		})
	}
	t.Cleanup(func() { close(done); wg.Wait() })
	return &heartbeatServer{f, f.server.raft}
}

type writerFunc func([]byte)

func (f writerFunc) Write(p []byte) (int, error) { f(p); return len(p), nil }

// heartbeat sends one of the given leader as NetworkTransport does.
func (h *heartbeatServer) heartbeat(leader *followerServer, term uint64) chan RPCResponse {
	answer := make(chan RPCResponse, 1)
	go h.raft.processHeartbeat(RPC{RespChan: answer, Command: &AppendEntriesRequest{
		RPCHeader: RPCHeader{ProtocolVersion: 3, ID: []byte(leader.id), Addr: []byte(leader.addr)},
		Term:      term,
	}})
	return answer
}

// appendEntries sends a request that keeps the server busy. The sender need not wait
// so long, so its answer does not count.
func (h *heartbeatServer) appendEntries(leader *followerServer, term uint64, prev asked, entries ...*Log) {
	go func() {
		_ = h.trans.AppendEntries(h.server.id, h.server.addr, &AppendEntriesRequest{
			RPCHeader:    RPCHeader{ProtocolVersion: 3, ID: []byte(leader.id), Addr: []byte(leader.addr)},
			Term:         term,
			PrevLogEntry: prev.index,
			PrevLogTerm:  prev.term,
			Entries:      entries,
		}, &AppendEntriesResponse{})
	}()
}

func (h *heartbeatServer) answered(answer chan RPCResponse) *AppendEntriesResponse {
	h.t.Helper()
	select {
	case got := <-answer:
		require.NoError(h.t, got.Error)
		return got.Response.(*AppendEntriesResponse)
	case <-time.After(20 * time.Second):
		require.FailNow(h.t, "no answer to a heartbeat")
		return nil
	}
}

func (h *heartbeatServer) vote(candidate *followerServer, term uint64) bool {
	h.t.Helper()
	var resp RequestVoteResponse
	require.NoError(h.t, h.trans.RequestVote(h.server.id, h.server.addr, &RequestVoteRequest{
		RPCHeader:    RPCHeader{ProtocolVersion: 3, ID: []byte(candidate.id), Addr: []byte(candidate.addr)},
		Term:         term,
		LastLogIndex: 1000,
		LastLogTerm:  term - 1,
		// So it may vote although it knows a leader.
		LeadershipTransfer: true,
	}, &resp))
	return resp.Granted
}

func (h *heartbeatServer) storedTerm() uint64 {
	term, err := h.server.disk.GetUint64(keyCurrentTerm)
	require.NoError(h.t, err)
	return term
}

func (h *heartbeatServer) storedVote() (uint64, string) {
	term, err := h.server.disk.GetUint64(keyLastVoteTerm)
	require.NoError(h.t, err)
	candidate, err := h.server.disk.Get(keyLastVoteCand)
	require.NoError(h.t, err)
	return term, string(candidate)
}

// elect lets the server stand for election, as at the end of a leadership transfer.
func (h *heartbeatServer) elect() {
	h.t.Helper()
	require.NoError(h.t, h.trans.TimeoutNow(h.server.id, h.server.addr,
		&TimeoutNowRequest{RPCHeader: RPCHeader{ProtocolVersion: 3}}, &TimeoutNowResponse{}))
}

// The heartbeat has a newer term, and the server votes in a still newer one
// meanwhile. Then it stands for election itself.
func TestRaft_Heartbeat_OneVoteInATerm(t *testing.T) {
	h := newHeartbeatServer(t, nil)
	old, next := h.cluster.servers[1], h.cluster.servers[2]
	voted := make(chan struct{})
	h.server.disk.set(func() {
		h.server.disk.beforeStable = func(key []byte, value uint64) {
			if bytes.Equal(key, keyCurrentTerm) && value == heartbeatTerm+1 && !onMainGoroutine() {
				<-voted
			}
		}
	})
	answer := h.heartbeat(old, heartbeatTerm+1)
	require.True(t, eventually(20*time.Second, func() bool {
		return len(answer) == 1 || heartbeatAt("SetUint64")
	}))
	require.True(t, h.vote(next, heartbeatTerm+2))
	close(voted)
	h.answered(answer)

	assert.EqualValues(t, heartbeatTerm+2, h.raft.getCurrentTerm(), "the term fell back in the memory")
	assert.EqualValues(t, heartbeatTerm+2, h.storedTerm(), "the term fell back in the stable store")
	h.elect()
	require.True(t, eventually(20*time.Second, func() bool { return h.raft.State() == Leader }))
	term, candidate := h.storedVote()
	require.False(t, term == heartbeatTerm+2 && candidate != string(next.addr), "a second vote in term %d, now for %s", term, candidate)
}

// The server has won an election, and a heartbeat with a newer term comes before it
// begins to lead.
func TestRaft_Heartbeat_LeadsInItsOwnTerm(t *testing.T) {
	var h *heartbeatServer
	answers := make(chan chan RPCResponse, 1)
	h = newHeartbeatServer(t, func(line string) {
		if !strings.Contains(line, "election won") {
			return
		}
		answer := h.heartbeat(h.cluster.servers[2], heartbeatTerm+2)
		if !eventually(20*time.Second, func() bool { return len(answer) == 1 || heartbeatWaits() }) {
			t.Error("the heartbeat has no answer and does not wait")
		}
		answers <- answer
	})
	var wrong atomic.Uint64
	h.server.disk.set(func() {
		h.server.disk.beforeLogs = func() {
			if h.raft.State() == Leader && h.raft.getCurrentTerm() != heartbeatTerm+1 {
				wrong.Store(h.raft.getCurrentTerm())
			}
		}
	})
	h.elect()
	require.True(t, h.answered(<-answers).Success)
	require.True(t, eventually(20*time.Second, func() bool {
		return wrong.Load() != 0 || h.raft.State() == Follower && h.raft.getCurrentTerm() == heartbeatTerm+2
	}))
	require.Zero(t, wrong.Load(), "the server leads in the term of another leader")
}

// A leader hears by a heartbeat that there is a newer one. It must not write an
// entry of its own with the term of the other: nobody can tell it from the entry of
// the real leader at the same index.
func TestRaft_Heartbeat_OldLeaderWritesNothing(t *testing.T) {
	h := newHeartbeatServer(t, nil)
	h.elect()
	require.True(t, eventually(20*time.Second, func() bool {
		return h.raft.State() == Leader && h.raft.getCommitIndex() == askedSnapIndex+1
	}))
	h.leader, h.term = h.cluster.servers[2], heartbeatTerm+2
	require.True(t, h.answered(h.heartbeat(h.leader, h.term)).Success)
	err := h.raft.Apply([]byte("of the old leader"), 0).Error()

	first := asked{askedSnapIndex + 1, heartbeatTerm + 1}
	require.True(t, h.send(first, []asked{{first.index + 1, h.term}}, first.index+1))
	require.True(t, eventually(20*time.Second, func() bool { return len(h.server.state()) == 2 }))
	require.Equal(t, []string{"snapshot", "22 of term 6"}, h.server.state(), "the state machine has an entry that the leader does not have")
	require.Error(t, err)
}

// A server writes the entries of a new leader to a slow disk. The leader must hear
// from it all the time, or it steps down. Its first heartbeat comes when the server
// does not know it yet.
func TestRaft_Heartbeat_AnsweredWhileTheDiskIsBusy(t *testing.T) {
	h := newHeartbeatServer(t, nil)
	h.leader, h.term = h.cluster.servers[1], heartbeatTerm+1
	termNow, termGo, logsNow, logsGo := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	h.server.disk.set(func() {
		h.server.disk.beforeStable = func([]byte, uint64) { close(termNow); <-termGo }
		h.server.disk.beforeLogs = func() { close(logsNow); <-logsGo }
	})
	h.appendEntries(h.leader, h.term, asked{askedSnapIndex, askedSnapTerm}, asked{askedSnapIndex + 1, h.term}.entry())
	<-termNow
	first := h.heartbeat(h.leader, h.term)
	waits := eventually(20*time.Second, heartbeatWaits)
	close(termGo)
	<-logsNow
	defer close(logsGo)
	require.True(t, waits)

	require.True(t, h.answered(first).Success)
	require.True(t, h.answered(h.heartbeat(h.leader, h.term)).Success)
	old := h.answered(h.heartbeat(h.cluster.servers[2], h.term-1))
	require.False(t, old.Success)
	require.Equal(t, h.term, old.Term)
}

// A server was busy for longer than its heartbeat timeout, and a new leader began
// meanwhile. Its heartbeat waits, so the server must not stand for election.
func TestRaft_Heartbeat_WaitingOneIsAContact(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for range 16 { // which of the two the server sees first is by chance
		busy, free := make(chan struct{}), make(chan struct{})
		var answer chan RPCResponse
		var tooEarly atomic.Bool
		h := newHeartbeatServer(t, func(line string) {
			switch {
			case strings.Contains(line, "failed to get previous log"):
				close(busy)
				<-free
			case strings.Contains(line, "starting election") && len(answer) == 0:
				tooEarly.Store(true)
			}
		})
		old, next := h.cluster.servers[1], h.cluster.servers[2]
		h.appendEntries(old, heartbeatTerm, asked{1000, heartbeatTerm})
		<-busy
		conf := h.raft.ReloadableConfig()
		conf.HeartbeatTimeout, conf.ElectionTimeout = timeout, timeout
		err := h.raft.ReloadConfig(conf)
		answer = h.heartbeat(next, heartbeatTerm+1)
		waits := eventually(20*time.Second, func() bool {
			return heartbeatWaits() && time.Since(h.raft.LastContact()) > timeout
		})
		close(free)
		require.NoError(t, err)
		require.True(t, waits)
		require.True(t, h.answered(answer).Success)
		require.False(t, tooEarly.Load(), "it stands for election while a leader waits for its answer")
	}
}
