// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-msgpack/codec"
	"github.com/stretchr/testify/require"
)

// These tests are about a follower whose last snapshot came from the leader. The
// entries below it are not in its log, or only some of them, and its log can go
// on behind it with entries that no other server has.

var errDisk = errors.New("the disk has a fault")

// followerDisk is what a server finds again after a restart. After the end of
// the server no write reaches it.
type followerDisk struct {
	*InmemStore // only as the stable store
	snaps       *FileSnapshotStore

	lock        sync.Mutex
	logs        map[uint64]*Log
	ended       bool
	failNext    int    // so many writes into the log fail
	unread      uint64 // the entry at this index cannot be read
	keep        int    // so many deletions fail, and leave a half of the range
	noGaps      bool   // the log cannot have a gap
	removeFails int    // so many snapshots cannot be removed
	endsIn      int    // the server ends after so many changes, and nothing more comes here
	hold        func() // called once, when the next snapshot begins

	beforeStable func(key []byte, value uint64) // called before each number goes into the stable store
	beforeLogs   func()                         // called before entries go into the log

	configuration Configuration // of the snapshots that a test writes
}

func (d *followerDisk) IsMonotonic() bool { return d.noGaps }

// change says whether a change reaches the disk. The caller holds the lock.
func (d *followerDisk) change() bool {
	if d.ended {
		return false
	}
	if d.endsIn > 0 {
		d.endsIn--
		d.ended = d.endsIn == 0
	}
	return true
}

func (d *followerDisk) hasEnded() bool {
	d.lock.Lock()
	defer d.lock.Unlock()
	return d.ended
}

func (d *followerDisk) edge(better func(a, b uint64) bool) (uint64, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	var found uint64
	for i := range d.logs {
		if found == 0 || better(i, found) {
			found = i
		}
	}
	return found, nil
}

func (d *followerDisk) FirstIndex() (uint64, error) {
	return d.edge(func(a, b uint64) bool { return a < b })
}

func (d *followerDisk) LastIndex() (uint64, error) {
	return d.edge(func(a, b uint64) bool { return a > b })
}

func (d *followerDisk) GetLog(index uint64, out *Log) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	if index == d.unread && index > 0 {
		return errDisk
	}
	l, ok := d.logs[index]
	if !ok {
		return ErrLogNotFound
	}
	*out = *l
	return nil
}

func (d *followerDisk) StoreLog(l *Log) error { return d.StoreLogs([]*Log{l}) }

func (d *followerDisk) StoreLogs(logs []*Log) error {
	d.lock.Lock()
	before := d.beforeLogs
	d.lock.Unlock()
	if before != nil {
		before()
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	if !d.change() {
		return errDisk
	}
	if d.failNext > 0 {
		d.failNext--
		return errDisk
	}
	for _, l := range logs {
		d.logs[l.Index] = l
	}
	return nil
}

func (d *followerDisk) DeleteRange(first, last uint64) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	if !d.change() {
		return errDisk
	}
	var err error
	if d.keep > 0 {
		// A range that has the end of the log goes from its end, any other from its
		// start. So the log has no hole if the server ends here.
		d.keep--
		err = errDisk
		begin, end := last, first
		for i := range d.logs {
			if first <= i && i <= last {
				begin, end = min(begin, i), max(end, i)
			}
		}
		if _, goesOn := d.logs[end+1]; goesOn {
			first, last = begin, begin+(end-begin)/2
		} else {
			first, last = end-(end-begin)/2, end
		}
	}
	for i := range d.logs {
		if first <= i && i <= last {
			delete(d.logs, i)
		}
	}
	return err
}

func (d *followerDisk) List() ([]*SnapshotMeta, error) { return d.snaps.List() }

func (d *followerDisk) Open(id string) (*SnapshotMeta, io.ReadCloser, error) {
	return d.snaps.Open(id)
}

func (d *followerDisk) Remove(id string) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	if !d.change() {
		return errDisk
	}
	if d.removeFails > 0 {
		d.removeFails--
		return errDisk
	}
	return d.snaps.Remove(id)
}

func (d *followerDisk) Create(version SnapshotVersion, index, term uint64, configuration Configuration,
	configurationIndex uint64, trans Transport) (SnapshotSink, error) {
	d.lock.Lock()
	hold := d.hold
	d.hold = nil
	d.lock.Unlock()
	if hold != nil {
		hold()
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	if !d.change() {
		return nil, errDisk
	}
	return d.snaps.Create(version, index, term, configuration, configurationIndex, trans)
}

type followerServer struct {
	id    ServerID
	addr  ServerAddress
	conf  *Config
	disk  *followerDisk
	raft  *Raft // nil while the server is down
	fsm   *MockFSM
	trans *InmemTransport
	cut   bool
}

type followerCluster struct {
	t       *testing.T
	servers []*followerServer
	wrap    func(*followerServer) FSM
}

func newFollowerCluster(t *testing.T, size int, change func(*Config)) *followerCluster {
	t.Helper()
	c := &followerCluster{t: t}
	for i := range size {
		snaps, err := NewFileSnapshotStoreWithLogger(t.TempDir(), 2, newTestLogger(t))
		require.NoError(t, err)
		snaps.noSync = true
		conf := inmemConfig(t)
		conf.HeartbeatTimeout = 200 * time.Millisecond
		conf.ElectionTimeout = 200 * time.Millisecond
		conf.LeaderLeaseTimeout = 200 * time.Millisecond
		conf.LocalID = ServerID(fmt.Sprintf("s%d", i))
		conf.Logger = newTestLoggerWithPrefix(t, string(conf.LocalID))
		if change != nil {
			change(conf)
		}
		s := &followerServer{
			id:   conf.LocalID,
			addr: ServerAddress("addr-" + string(conf.LocalID)),
			conf: conf,
			disk: &followerDisk{InmemStore: NewInmemStore(), snaps: snaps, logs: map[uint64]*Log{}},
		}
		c.servers = append(c.servers, s)
	}
	for _, s := range c.servers {
		s.disk.configuration = c.configuration()
		_, trans := NewInmemTransport(s.addr)
		require.NoError(t, BootstrapCluster(s.conf, s.disk, s.disk, s.disk, trans, c.configuration()))
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			c.stop(s)
		}
	})
	return c
}

func (c *followerCluster) configuration() (out Configuration) {
	for _, s := range c.servers {
		out.Servers = append(out.Servers, Server{ID: s.id, Address: s.addr})
	}
	return out
}

// start begins the servers with what their disks hold, and empty state machines.
func (c *followerCluster) start(servers ...*followerServer) {
	c.t.Helper()
	for _, s := range servers {
		s.disk.lock.Lock()
		s.disk.ended, s.disk.failNext, s.disk.keep, s.disk.endsIn = false, 0, 0, 0
		s.disk.lock.Unlock()
		s.fsm = &MockFSM{}
		_, s.trans = NewInmemTransportWithTimeout(s.addr, 500*time.Millisecond)
		s.cut = false
		fsm := FSM(s.fsm)
		if c.wrap != nil {
			fsm = c.wrap(s)
		}
		r, err := NewRaft(s.conf, fsm, s.disk, s.disk, s.disk, s.trans)
		require.NoError(c.t, err)
		s.raft = r
	}
	c.connect()
}

// stop ends a server at once: nothing more reaches its disk.
func (c *followerCluster) stop(s *followerServer) {
	if s.raft == nil {
		return
	}
	s.disk.lock.Lock()
	s.disk.ended = true
	s.disk.lock.Unlock()
	c.cutOff(s)
	if err := s.raft.Shutdown().Error(); err != nil {
		c.t.Error(err)
	}
	s.raft = nil
}

// recover ends all servers and recovers each with what it has.
func (c *followerCluster) recover() {
	c.t.Helper()
	for _, s := range c.servers {
		c.stop(s)
		s.disk.ended, s.disk.failNext, s.disk.keep, s.disk.endsIn = false, 0, 0, 0
		_, trans := NewInmemTransport(s.addr)
		require.NoError(c.t, RecoverCluster(s.conf, &MockFSM{}, s.disk, s.disk, s.disk, trans, c.configuration()))
	}
}

func (c *followerCluster) connect() {
	for _, a := range c.servers {
		for _, b := range c.servers {
			if a != b && a.raft != nil && b.raft != nil && !a.cut && !b.cut {
				a.trans.Connect(b.addr, b.trans)
			}
		}
	}
}

func (c *followerCluster) cutOff(s *followerServer) {
	s.cut = true
	s.trans.DisconnectAll()
	for _, o := range c.servers {
		if o != s && o.trans != nil {
			o.trans.Disconnect(s.addr)
		}
	}
}

func eventually(limit time.Duration, cond func() bool) bool {
	for end := time.Now().Add(limit); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

func (c *followerCluster) leader() *followerServer {
	for _, s := range c.servers {
		if s.raft != nil && !s.cut && s.raft.State() == Leader {
			return s
		}
	}
	return nil
}

func (c *followerCluster) others(s *followerServer) []*followerServer {
	return slices.DeleteFunc(slices.Clone(c.servers), func(o *followerServer) bool { return o == s })
}

// write gives an entry to the leader, and reports whether it was confirmed.
func (c *followerCluster) write(limit time.Duration, what string) bool {
	l := c.leader()
	if l == nil {
		return false
	}
	done := make(chan error, 1)
	go func() { done <- l.raft.Apply([]byte(what), 0).Error() }()
	select {
	case err := <-done:
		return err == nil
	case <-time.After(limit):
		return false
	}
}

// mustWrite writes entries until each is confirmed. An entry whose leader was
// lost can be there twice.
func (c *followerCluster) mustWrite(what string, n int) {
	c.t.Helper()
	for i := range n {
		entry := fmt.Sprintf("%s %d", what, i)
		require.True(c.t, eventually(20*time.Second, func() bool { return c.write(5*time.Second, entry) }),
			"no write is possible:%s", c)
	}
}

func (s *followerServer) state() []string {
	var out []string
	for _, l := range s.fsm.Logs() {
		out = append(out, string(l))
	}
	return out
}

func (s *followerServer) String() string {
	if s.raft == nil {
		return string(s.id) + " is down"
	}
	first, _ := s.disk.FirstIndex()
	last, lastTerm := s.raft.getLastLog()
	snap, snapTerm := s.raft.getLastSnapshot()
	return fmt.Sprintf("%s %-9s term=%d log=%d..%d(t%d) snapshot=%d(t%d) commit=%d applied=%d entries=%d", s.id, s.raft.State(),
		s.raft.getCurrentTerm(), first, last, lastTerm, snap, snapTerm, s.raft.getCommitIndex(), s.raft.getLastApplied(), len(s.fsm.Logs()))
}

func (c *followerCluster) String() string {
	text := ""
	for _, s := range c.servers {
		text += "\n  " + s.String()
	}
	return text
}

func (c *followerCluster) requireSame() {
	c.t.Helper()
	require.True(c.t, eventually(10*time.Second, func() bool {
		for _, s := range c.servers[1:] {
			if !slices.Equal(s.state(), c.servers[0].state()) {
				return false
			}
		}
		return true
	}), "the state machines of the servers differ:%s", c)
}

// A server got the snapshot of the leader and then one entry that nobody else
// has. The previous entry of the next leader is the last one of the snapshot.
func TestRaft_BehindSnapshot_EntryOfALostLeader(t *testing.T) {
	c := newFollowerCluster(t, 3, nil)
	c.start(c.servers...)
	c.mustWrite("before", 3)
	c.requireSame()
	first := c.servers[0]
	c.stop(first)
	c.mustWrite("after", 5)
	require.True(t, eventually(10*time.Second, func() bool { return c.leader() != nil }))
	l := c.leader()
	last, term := l.raft.getLastLog()
	require.True(t, eventually(10*time.Second, func() bool {
		for _, s := range c.others(first) {
			if s.raft.getLastApplied() != last {
				return false
			}
		}
		return true
	}), "%s", c)
	// What the first server has on its disk after it installed the snapshot.
	first.disk.ended = false
	sink, err := first.disk.Create(1, last, term, c.configuration(), 1, l.trans)
	require.NoError(t, err)
	require.NoError(t, codec.NewEncoder(sink, &codec.MsgpackHandle{}).Encode(l.fsm.Logs()))
	require.NoError(t, sink.Close())
	first.disk.logs[last+1] = &Log{Index: last + 1, Term: term, Type: LogCommand, Data: []byte("never")}

	// Another election, in which nobody asks the first server.
	c.stop(l)
	c.start(l)
	c.mustWrite("again", 1)
	c.start(first)
	c.mustWrite("last", 1)
	c.requireSame()
	require.NotContains(t, first.state(), "never")
}

// The first writes behind the snapshot fail. At each failure the leader goes one
// entry further back, below the snapshot.
func TestRaft_BehindSnapshot_StoreFails(t *testing.T) {
	for _, failures := range []int{1, 4} {
		t.Run(fmt.Sprintf("failures=%d", failures), func(t *testing.T) {
			c := newFollowerCluster(t, 3, nil)
			c.start(c.servers...)
			c.mustWrite("before", 3)
			c.requireSame()
			first := c.servers[0]
			c.stop(first)
			c.mustWrite("after", 8)
			for _, s := range c.others(first) {
				require.NoError(t, s.raft.Snapshot().Error())
			}
			// Only the last entries stay in the log of the others, so the first
			// server needs the snapshot, but the leader can go back below it.
			for _, s := range c.others(first) {
				end, err := s.disk.LastIndex()
				require.NoError(t, err)
				require.NoError(t, s.disk.DeleteRange(1, end-6))
			}
			c.start(first)
			require.True(t, eventually(10*time.Second, func() bool {
				snap, _ := first.raft.getLastSnapshot()
				return snap > 0 && first.raft.getLastApplied() >= snap
			}), "%s", c)
			first.disk.lock.Lock()
			first.disk.failNext = failures
			first.disk.lock.Unlock()
			c.mustWrite("last", 3)
			c.requireSame()
		})
	}
}

// asked is an entry in a request to a follower, or in its log.
type asked struct{ index, term uint64 }

func askedRun(first, last, term uint64) (out []asked) {
	for i := first; i <= last; i++ {
		out = append(out, asked{i, term})
	}
	return out
}

func (a asked) entry() *Log {
	return &Log{Index: a.index, Term: a.term, Data: []byte(fmt.Sprintf("%d of term %d", a.index, a.term))}
}

// The end of the last snapshot of an askedFollower.
const askedSnapIndex, askedSnapTerm = 20, 3

// askedFollower is a follower with a snapshot, which a given log was on the disk
// with when it started. The test is its leader.
type askedFollower struct {
	t       *testing.T
	cluster *followerCluster
	server  *followerServer
	leader  *followerServer
	term    uint64 // of the leader
	trans   *InmemTransport
}

func newAskedFollower(t *testing.T, log []asked) *askedFollower {
	t.Helper()
	f := newAskedDisk(t, log)
	f.start()
	return f
}

func (f *askedFollower) start() {
	f.t.Helper()
	f.cluster.start(f.server)
	f.trans.Connect(f.server.addr, f.server.trans)
}

func newAskedDisk(t *testing.T, log []asked) *askedFollower {
	t.Helper()
	c := newFollowerCluster(t, 3, func(conf *Config) {
		// It must not stand for election while the test asks.
		conf.HeartbeatTimeout, conf.ElectionTimeout = time.Minute, time.Minute
		conf.TrailingLogs = 0
	})
	f := &askedFollower{t: t, cluster: c, server: c.servers[0], leader: c.servers[1], term: 9}
	disk := f.server.disk
	require.NoError(t, disk.DeleteRange(1, 1))
	for _, e := range log {
		disk.logs[e.index] = e.entry()
	}
	_, f.trans = NewInmemTransport(f.leader.addr)
	addSnapshot(t, disk, asked{askedSnapIndex, askedSnapTerm})
	return f
}

func (f *askedFollower) send(prev asked, entries []asked, commit uint64) bool {
	f.t.Helper()
	return f.ask(prev, entries, commit).Success
}

func (f *askedFollower) ask(prev asked, entries []asked, commit uint64) AppendEntriesResponse {
	f.t.Helper()
	req := &AppendEntriesRequest{
		RPCHeader:         RPCHeader{ProtocolVersion: 3, ID: []byte(f.leader.id), Addr: []byte(f.leader.addr)},
		Term:              f.term,
		PrevLogEntry:      prev.index,
		PrevLogTerm:       prev.term,
		LeaderCommitIndex: commit,
	}
	for _, e := range entries {
		req.Entries = append(req.Entries, e.entry())
	}
	var resp AppendEntriesResponse
	require.NoError(f.t, f.trans.AppendEntries(f.server.id, f.server.addr, req, &resp))
	return resp
}

// addSnapshot writes a snapshot with the one entry "snapshot".
func addSnapshot(t *testing.T, disk *followerDisk, last asked) {
	t.Helper()
	_, trans := NewInmemTransport("")
	sink, err := disk.Create(1, last.index, last.term, disk.configuration, 1, trans)
	require.NoError(t, err)
	require.NoError(t, codec.NewEncoder(sink, &codec.MsgpackHandle{}).Encode([][]byte{[]byte("snapshot")}))
	require.NoError(t, sink.Close())
}

// snapshots returns the ends of the snapshots on the disk, from the newest on.
func (f *askedFollower) snapshots() (out []asked) {
	f.t.Helper()
	list, err := f.server.disk.snaps.getSnapshots()
	require.NoError(f.t, err)
	for _, s := range list {
		out = append(out, asked{s.Index, s.Term})
	}
	return out
}

func (f *askedFollower) log() (out []asked) {
	disk := f.server.disk
	disk.lock.Lock()
	defer disk.lock.Unlock()
	for i, l := range disk.logs {
		out = append(out, asked{i, l.Term})
	}
	slices.SortFunc(out, func(a, b asked) int { return int(a.index) - int(b.index) })
	return out
}

// One request to a follower.
func TestRaft_BehindSnapshot_Requests(t *testing.T) {
	tests := []struct {
		name    string
		log     []asked // of the follower
		unread  uint64
		prev    asked
		entries []asked
		commit  uint64
		success bool
		want    []asked // the log after it
		applied uint64
	}{
		{name: "the entry behind the snapshot conflicts",
			log: askedRun(21, 21, 3), prev: asked{20, 3}, entries: askedRun(21, 22, 4), commit: 22,
			success: true, want: askedRun(21, 22, 4), applied: 22},
		{name: "the previous entry behind the snapshot conflicts",
			log: askedRun(21, 22, 3), prev: asked{21, 4}, entries: askedRun(22, 22, 4), commit: 22,
			want: askedRun(21, 22, 3), applied: 20},
		{name: "the last entry of the snapshot conflicts",
			log: askedRun(21, 21, 3), prev: asked{20, 2}, entries: askedRun(21, 21, 4), commit: 21,
			want: askedRun(21, 21, 3), applied: 20},
		{name: "an older version left other entries below the snapshot",
			log: slices.Concat(askedRun(15, 19, 2), askedRun(20, 24, 3)), prev: asked{14, 2}, entries: askedRun(15, 18, 3), commit: 20,
			success: true, want: slices.Concat(askedRun(15, 19, 2), askedRun(20, 24, 3)), applied: 20},
		{name: "the same, and the previous entry is another one too",
			log: slices.Concat(askedRun(15, 19, 2), askedRun(20, 24, 3)), prev: asked{17, 3}, entries: askedRun(18, 20, 3), commit: 20,
			success: true, want: slices.Concat(askedRun(15, 19, 2), askedRun(20, 24, 3)), applied: 20},
		{name: "the snapshot covers the previous entry",
			log: askedRun(21, 21, 3), prev: asked{17, 3}, entries: slices.Concat(askedRun(18, 21, 3), askedRun(22, 22, 9)), commit: 22,
			success: true, want: slices.Concat(askedRun(21, 21, 3), askedRun(22, 22, 9)), applied: 22},
		{name: "the snapshot covers the previous entry, and our log is empty",
			prev: asked{17, 3}, entries: askedRun(18, 21, 3), commit: 21,
			success: true, want: askedRun(21, 21, 3), applied: 21},
		{name: "the same, and the request ends below the end of the snapshot",
			prev: asked{17, 3}, entries: askedRun(18, 19, 3), commit: 21,
			success: true, applied: 20},
		{name: "the snapshot covers all entries",
			log: askedRun(21, 21, 3), prev: asked{10, 2}, entries: askedRun(11, 14, 2), commit: 30,
			success: true, want: askedRun(21, 21, 3), applied: 20},
		{name: "from the first entry on",
			log: askedRun(21, 21, 3), entries: askedRun(1, 21, 3), commit: 21,
			success: true, want: askedRun(21, 21, 3), applied: 21},
		{name: "the previous entry cannot be in the snapshot",
			log: askedRun(21, 21, 3), prev: asked{17, 4}, entries: askedRun(18, 18, 4), commit: 18,
			want: askedRun(21, 21, 3), applied: 20},
		{name: "an entry cannot be in the snapshot",
			log: askedRun(21, 21, 3), prev: asked{12, 1}, entries: askedRun(13, 18, 4), commit: 18,
			want: askedRun(21, 21, 3), applied: 20},
		{name: "the same, and our log is empty",
			prev: asked{12, 1}, entries: askedRun(13, 18, 4), commit: 18, applied: 20},
		{name: "another entry in the place of the last one of the snapshot",
			log: askedRun(21, 21, 3), prev: asked{18, 2}, entries: askedRun(19, 21, 2), commit: 21,
			want: askedRun(21, 21, 3), applied: 20},
		{name: "a gap behind the snapshot",
			log: askedRun(21, 21, 3), prev: asked{23, 3}, entries: askedRun(24, 24, 3), commit: 24,
			want: askedRun(21, 21, 3), applied: 20},
		{name: "the previous entry cannot be read",
			log: askedRun(15, 23, 3), unread: 22, prev: asked{22, 3}, entries: askedRun(23, 24, 3), commit: 24,
			want: askedRun(15, 23, 3), applied: 20},
		{name: "an entry cannot be read",
			log: askedRun(15, 23, 3), unread: 22, prev: asked{21, 3}, entries: askedRun(22, 24, 3), commit: 24,
			want: askedRun(15, 23, 3), applied: 20},
		{name: "our log has entries behind the compared ones",
			log: askedRun(21, 24, 3), prev: asked{21, 3}, commit: 24,
			success: true, want: askedRun(21, 24, 3), applied: 21},
		{name: "the same behind sent entries",
			log: askedRun(21, 24, 3), prev: asked{20, 3}, entries: askedRun(21, 22, 3), commit: 24,
			success: true, want: askedRun(21, 24, 3), applied: 22},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAskedFollower(t, tt.log)
			s := f.server
			s.disk.lock.Lock()
			s.disk.unread = tt.unread
			s.disk.lock.Unlock()
			require.Equal(t, tt.success, f.send(tt.prev, tt.entries, tt.commit))
			require.Equal(t, tt.want, f.log())
			require.Equal(t, tt.applied, s.raft.getLastApplied())

			if commit := s.raft.getCommitIndex(); tt.success && commit > askedSnapIndex {
				// A request that compares less does not take the commit back.
				require.True(t, f.send(asked{askedSnapIndex, askedSnapTerm}, nil, commit+5))
				require.Equal(t, commit, s.raft.getCommitIndex())
			}
		})
	}
}

// The entries that conflict are deleted, and the write of the new ones fails.
// The log ends in the hole then, and the next request has to be right with it.
func TestRaft_BehindSnapshot_StoreFailsAfterConflict(t *testing.T) {
	f := newAskedFollower(t, askedRun(21, 21, 3))
	f.server.disk.lock.Lock()
	f.server.disk.failNext = 1
	f.server.disk.lock.Unlock()
	require.False(t, f.send(asked{18, 2}, slices.Concat(askedRun(19, 20, 3), askedRun(21, 21, 4)), 21))
	index, term := f.server.raft.getLastEntry()
	require.Equal(t, asked{askedSnapIndex, askedSnapTerm}, asked{index, term}, "it votes with an entry that it never had")
	require.True(t, f.send(asked{20, 3}, askedRun(21, 21, 4), 21))
	require.Equal(t, askedRun(21, 21, 4), f.log())
}

// install sends a snapshot with the one entry "snapshot of the leader".
func (f *askedFollower) install(last asked) bool {
	f.t.Helper()
	ok, err := f.tryInstall(last)
	require.NoError(f.t, err)
	return ok
}

func (f *askedFollower) tryInstall(last asked) (bool, error) {
	f.t.Helper()
	var data bytes.Buffer
	require.NoError(f.t, codec.NewEncoder(&data, &codec.MsgpackHandle{}).Encode([][]byte{[]byte("snapshot of the leader")}))
	var resp InstallSnapshotResponse
	err := f.trans.InstallSnapshot(f.server.id, f.server.addr, &InstallSnapshotRequest{
		RPCHeader:          RPCHeader{ProtocolVersion: 3, ID: []byte(f.leader.id), Addr: []byte(f.leader.addr)},
		SnapshotVersion:    1,
		Term:               f.term,
		LastLogIndex:       last.index,
		LastLogTerm:        last.term,
		Configuration:      EncodeConfiguration(f.cluster.configuration()),
		ConfigurationIndex: 1,
		Size:               int64(data.Len()),
	}, &resp, &data)
	return resp.Success, err
}

// The follower gets a snapshot. Its log stays if it belongs to it.
func TestRaft_BehindSnapshot_InstalledOverALog(t *testing.T) {
	tests := []struct {
		name  string
		log   []asked
		last  asked // of the snapshot
		want  []asked
		entry asked // the last one of the server
	}{
		{"a lost leader, below the end", askedRun(21, 24, 3), asked{25, 4}, nil, asked{25, 4}},
		{"a lost leader, up to the end", askedRun(21, 25, 3), asked{25, 4}, nil, asked{25, 4}},
		{"a lost leader, behind the end", askedRun(21, 27, 3), asked{25, 4}, nil, asked{25, 4}},
		{"the log has the last entry", askedRun(21, 27, 3), asked{25, 3}, askedRun(21, 27, 3), asked{27, 3}},
		{"the same, and no entry is behind it", askedRun(21, 25, 3), asked{25, 3}, askedRun(21, 25, 3), asked{25, 3}},
		{"no log", nil, asked{25, 3}, nil, asked{25, 3}},
		// The server has just started, so it does not know what is committed.
		{"the snapshot that it has", askedRun(21, 24, 3), asked{20, 3}, askedRun(21, 24, 3), asked{24, 3}},
	}
	for _, tt := range tests {
		for _, disk := range []string{"", "deletions fail", "no gaps"} {
			t.Run(tt.name+"/"+disk, func(t *testing.T) {
				f := newAskedFollower(t, tt.log)
				r := f.server.raft
				conf := r.config()
				conf.TrailingLogs = 10240 // only what is wrong goes
				r.conf.Store(conf)
				f.server.disk.lock.Lock()
				if disk == "deletions fail" {
					f.server.disk.keep = 3
				}
				f.server.disk.noGaps = disk == "no gaps"
				f.server.disk.lock.Unlock()
				require.True(t, f.install(tt.last))
				require.Equal(t, tt.want, f.log())
				index, term := r.getLastEntry()
				require.Equal(t, tt.entry, asked{index, term})
				require.True(t, f.send(tt.entry, askedRun(tt.entry.index+1, tt.entry.index+2, 9), tt.entry.index+2), "%s", f.server)
				require.Equal(t, tt.entry.index+2, r.getLastApplied())
			})
		}
	}
}

// The snapshot is on the disk, and the log cannot be deleted. The server neither
// answers nor does anything else with that log. It ends, and starts again.
func TestRaft_BehindSnapshot_EndsBeforeTheLogIsDeleted(t *testing.T) {
	f := newAskedFollower(t, askedRun(21, 27, 3))
	f.server.disk.lock.Lock()
	f.server.disk.keep = 1 << 30
	f.server.disk.unread = 25
	f.server.disk.lock.Unlock()
	ok, err := f.tryInstall(asked{25, 4})
	require.Error(t, err)
	require.False(t, ok)
	require.Equal(t, askedRun(21, 27, 3), f.log())
	f.cluster.stop(f.server)

	_, trans := NewInmemTransport(f.server.addr)
	f.server.disk.ended = false
	_, err = NewRaft(f.server.conf, &MockFSM{}, f.server.disk, f.server.disk, f.server.disk, trans)
	require.ErrorIs(t, err, errDisk, "the entry cannot be read")
	f.server.disk.unread = 0
	_, err = NewRaft(f.server.conf, &MockFSM{}, f.server.disk, f.server.disk, f.server.disk, trans)
	require.ErrorIs(t, err, errDisk, "the log cannot be deleted")

	f.start()
	require.Empty(t, f.log())
	require.True(t, f.send(asked{25, 4}, askedRun(26, 27, 4), 27), "%s", f.server)
	require.Equal(t, askedRun(26, 27, 4), f.log())
}

// A server starts with a log that an older version left, or with that from before
// its snapshot was installed.
func TestRaft_BehindSnapshot_StartsWithALog(t *testing.T) {
	tests := []struct {
		name  string
		log   []asked
		want  []asked
		entry asked
	}{
		{"the log goes on behind the snapshot", askedRun(21, 24, 3), askedRun(21, 24, 3), asked{24, 3}},
		{"the log has the last entry", askedRun(15, 24, 3), askedRun(15, 24, 3), asked{24, 3}},
		{"a hole at the end of the snapshot", slices.Concat(askedRun(15, 19, 3), askedRun(21, 24, 4)), askedRun(21, 24, 4), asked{24, 4}},
		{"another last entry, and right ones behind it", slices.Concat(askedRun(15, 20, 2), askedRun(21, 24, 3)), askedRun(21, 24, 3), asked{24, 3}},
		{"a lost leader, below the end", askedRun(15, 19, 2), nil, asked{20, 3}},
		{"a lost leader, up to the end", askedRun(15, 20, 2), nil, asked{20, 3}},
		{"a lost leader, behind the end", askedRun(15, 23, 2), nil, asked{20, 3}},
		{"a lost leader, only behind the end", askedRun(21, 23, 2), nil, asked{20, 3}},
		// Nothing tells these from right ones. They are behind the snapshot, so the
		// next leader compares them.
		{"a lost leader of a later term", askedRun(15, 23, 5), askedRun(21, 23, 5), asked{23, 5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAskedFollower(t, tt.log)
			require.Equal(t, tt.want, f.log())
			index, term := f.server.raft.getLastEntry()
			require.Equal(t, tt.entry, asked{index, term})
			require.True(t, f.send(asked{20, 3}, askedRun(21, 25, 9), 25), "%s", f.server)
			require.Equal(t, uint64(25), f.server.raft.getLastApplied())
		})
	}

	t.Run("a gap behind the snapshot", func(t *testing.T) {
		// The last snapshot was lost, and an older one took its place. The server
		// has confirmed what is missing, so it must not start without it.
		f := newAskedDisk(t, askedRun(23, 24, 3))
		_, trans := NewInmemTransport(f.server.addr)
		require.Panics(t, func() {
			_, _ = NewRaft(f.server.conf, &MockFSM{}, f.server.disk, f.server.disk, f.server.disk, trans)
		})
		require.Equal(t, askedRun(23, 24, 3), f.log())
	})
}

// The same with a real leader, which has no entry below the snapshot itself. So
// it can neither go further back nor send a snapshot that helps.
func TestRaft_BehindSnapshot_OldEntryAtItsEnd(t *testing.T) {
	for _, behind := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("behind=%d", behind), func(t *testing.T) {
			c := newFollowerCluster(t, 3, func(conf *Config) { conf.TrailingLogs = 10240 })
			first := c.servers[0]
			c.start(c.others(first)...)
			c.mustWrite("before", 10)
			last, _ := c.leader().raft.getLastLog()
			require.True(t, eventually(10*time.Second, func() bool {
				for _, s := range c.others(first) {
					if s.raft.getLastApplied() != last || len(s.state()) != 10 {
						return false
					}
				}
				return true
			}), "%s", c)
			var end, term uint64
			for _, s := range c.others(first) {
				require.NoError(t, s.raft.Snapshot().Error())
				end, term = s.raft.getLastSnapshot()
				c.stop(s)
				for i := uint64(2); i < end-3; i++ {
					first.disk.logs[i] = s.disk.logs[i]
				}
				s.disk.ended = false
				require.NoError(t, s.disk.DeleteRange(1, end))
			}
			for i := end - 3; i <= end+behind; i++ {
				first.disk.logs[i] = &Log{Index: i, Term: term - 1, Type: LogCommand, Data: []byte("never")}
			}
			require.NoError(t, first.disk.SetUint64(keyCurrentTerm, term))
			c.start(c.others(first)...)
			c.mustWrite("again", 1)
			c.start(first)
			c.mustWrite("last", 1)
			c.requireSame()
			require.NotContains(t, first.state(), "never")
		})
	}
}

// A server has entries of a lost leader and gets the snapshot of the next one. It
// takes its own next snapshot, as each server does, and leads later. Another
// server lacks the entries below it: it must not get the wrong ones.
func TestRaft_BehindSnapshot_LeadsWithOldEntries(t *testing.T) {
	for _, name := range []string{"below its end", "up to its end", "behind its end"} {
		t.Run(name, func(t *testing.T) {
			c := newFollowerCluster(t, 3, func(conf *Config) {
				conf.TrailingLogs, conf.MaxAppendEntries, conf.SnapshotThreshold = 10240, 4, 1<<40
			})
			first, other, slow := c.servers[0], c.servers[1], c.servers[2]
			c.start(other, slow)
			c.mustWrite("before", 6)
			require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(slow.state(), other.state()) }))
			common, term := slow.raft.getLastLog()
			c.stop(slow)
			c.stop(other)
			c.start(first, other)
			c.mustWrite("right", 8)
			require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(first.state(), other.state()) }))
			require.NoError(t, other.raft.Snapshot().Error())
			end, _ := other.raft.getLastSnapshot()
			c.stop(first)
			c.stop(other)
			// The first server lagged behind and had entries of its own instead. The
			// other one no longer has the entries that it lacks.
			for i := range first.disk.logs {
				if i > common {
					delete(first.disk.logs, i)
				}
			}
			last := map[string]uint64{"below its end": end - 1, "up to its end": end, "behind its end": end + 1}[name]
			for i := common + 1; i <= last; i++ {
				first.disk.logs[i] = &Log{Index: i, Term: term, Type: LogCommand, Data: []byte("never")}
			}
			other.disk.ended = false
			require.NoError(t, other.disk.DeleteRange(1, end))

			// It follows, and then it leads.
			for _, s := range []*followerServer{first, slow} {
				s.conf.HeartbeatTimeout, s.conf.ElectionTimeout = 2*time.Second, 2*time.Second
			}
			c.start(first, other)
			c.mustWrite("again", 2)
			require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(first.state(), other.state()) }), "%s", c)
			require.NoError(t, other.raft.LeadershipTransfer().Error())
			require.True(t, eventually(10*time.Second, func() bool { return c.leader() == first }), "%s", c)
			c.mustWrite("its own", 1)
			require.NoError(t, first.raft.Snapshot().Error())
			c.start(slow)
			c.mustWrite("last", 2)
			c.requireSame()
			require.NotContains(t, slow.state(), "never")
		})
	}
}

// The leader went back so far that it sends its snapshot, but the follower has a
// newer one, and its log no longer has the entries between the two.
func TestRaft_BehindSnapshot_OlderOneOfTheLeader(t *testing.T) {
	for _, known := range []string{"all the time", "told after a start", "told nothing after a start"} {
		t.Run(known, func(t *testing.T) {
			f := newAskedFollower(t, nil)
			s := f.server
			require.True(t, f.send(asked{20, 3}, askedRun(21, 24, 3), 24))
			require.True(t, eventually(10*time.Second, func() bool { return len(s.state()) == 5 }))
			require.NoError(t, s.raft.Snapshot().Error())
			require.Empty(t, f.log())
			before := s.state()
			if known != "all the time" {
				f.cluster.stop(s)
				f.cluster.start(s)
				f.trans.Connect(s.addr, s.trans)
			}
			if known == "told after a start" {
				// The leader tells it what is committed.
				require.True(t, f.send(asked{24, 3}, nil, 24))
			}
			r := s.raft

			require.True(t, f.install(asked{22, 3}))
			require.Equal(t, before, s.state(), "the state went back")
			require.Equal(t, uint64(24), r.getLastApplied())
			// The others could lose all that this server alone still has.
			var vote RequestVoteResponse
			require.NoError(t, f.trans.RequestVote(s.id, s.addr, &RequestVoteRequest{
				RPCHeader:    RPCHeader{ProtocolVersion: 3, ID: []byte(f.leader.id), Addr: []byte(f.leader.addr)},
				Term:         9,
				LastLogIndex: 22, LastLogTerm: 3,
				LeadershipTransfer: true,
			}, &vote))
			require.False(t, vote.Granted, "it votes for a server without the entries that it confirmed")

			require.True(t, f.send(asked{22, 3}, askedRun(23, 25, 3), 25))
			require.Equal(t, askedRun(25, 25, 3), f.log())
			want := append(slices.Clone(before), "25 of term 3")
			require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(want, s.state()) }))
		})
	}
}

// The snapshot of the leader comes while the follower writes its own.
func TestRaft_BehindSnapshot_OwnOneInProgress(t *testing.T) {
	// start gives a follower that has applied all up to 24. Its own snapshot has
	// begun and ends with the returned function.
	start := func(t *testing.T) (*askedFollower, func()) {
		f := newAskedFollower(t, nil)
		s := f.server
		require.True(t, f.send(asked{20, 3}, askedRun(21, 24, 3), 24))
		require.True(t, eventually(10*time.Second, func() bool { return len(s.state()) == 5 }))
		begun, goOn, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		s.disk.lock.Lock()
		s.disk.hold = func() { close(begun); <-goOn }
		s.disk.lock.Unlock()
		go func() { done <- s.raft.Snapshot().Error() }()
		<-begun
		return f, func() {
			close(goOn)
			require.NoError(t, <-done)
		}
	}

	t.Run("the one of the leader is older", func(t *testing.T) {
		f, end := start(t)
		before := f.server.state()
		ok := f.install(asked{22, 3})
		end()
		require.True(t, ok)
		require.True(t, f.send(asked{22, 3}, askedRun(23, 25, 3), 25))
		want := append(slices.Clone(before), "25 of term 3")
		require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(want, f.server.state()) }), "%s", f.server)
	})

	t.Run("the one of the leader is newer", func(t *testing.T) {
		f, end := start(t)
		ok := f.install(asked{30, 4})
		end()
		require.True(t, ok)
		index, term := f.server.raft.getLastSnapshot()
		require.Equal(t, asked{30, 4}, asked{index, term}, "the last snapshot went back")
		require.True(t, f.send(asked{30, 4}, askedRun(31, 31, 4), 31))
		want := []string{"snapshot of the leader", "31 of term 4"}
		require.True(t, eventually(10*time.Second, func() bool { return slices.Equal(want, f.server.state()) }), "%s", f.server)
	})
}

// The state of the follower can be one that no majority has. It keeps it until an
// entry of the leader proves it, and only then goes back.
func TestRaft_BehindSnapshot_StateThatNobodyHas(t *testing.T) {
	tests := []struct {
		name   string
		prev   asked
		entry  []asked
		proves bool
	}{
		{"an entry of a later term below its end", asked{15, 3}, askedRun(16, 16, 9), true},
		{"the same in the previous entry", asked{16, 9}, askedRun(17, 17, 9), true},
		{"another entry at its end", asked{19, 2}, askedRun(20, 20, 2), true},
		{"the same in the previous one", asked{20, 9}, askedRun(21, 21, 9), true},
		{"an entry that it can have", asked{15, 3}, askedRun(16, 16, 3), false},
		{"a later term behind its end", asked{20, 3}, askedRun(21, 21, 9), false},
		{"a previous entry that it does not have yet", asked{22, 9}, askedRun(23, 23, 9), false},
		{"a heartbeat", asked{}, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAskedFollower(t, nil)
			require.True(t, f.install(asked{15, 3}))
			require.Equal(t, []string{"snapshot"}, f.server.state(), "it went back without a proof")

			f.send(tt.prev, tt.entry, 0)
			require.True(t, f.install(asked{15, 3}))
			if !tt.proves {
				require.Equal(t, "snapshot", f.server.state()[0], "it went back without a proof")
				return
			}
			require.Equal(t, []string{"snapshot of the leader"}, f.server.state())
			require.Equal(t, uint64(15), f.server.raft.getLastApplied())
			snaps, err := f.server.disk.List()
			require.NoError(t, err)
			require.Len(t, snaps, 1, "the state that nobody has is still on the disk")
			require.Equal(t, uint64(15), snaps[0].Index)

			// The proof was about the state that is gone.
			require.True(t, f.send(asked{15, 3}, askedRun(16, 18, 9), 18))
			require.True(t, f.install(asked{15, 3}))
			require.Equal(t, uint64(18), f.server.raft.getLastApplied(), "it went back once more")
		})
	}
}

// After the proof no entry helps, also none that fits. The answer makes the leader go
// to its first entry at once, and not one entry back with each request.
func TestRaft_BehindSnapshot_OnlyASnapshotHelps(t *testing.T) {
	f := newAskedFollower(t, nil)
	require.False(t, f.send(asked{15, 3}, askedRun(16, 16, 9), 0))
	for _, got := range []AppendEntriesResponse{
		f.ask(asked{20, 3}, askedRun(21, 21, 9), 21),
		f.ask(asked{}, askedRun(1, 2, 1), 2),
	} {
		require.False(t, got.Success)
		require.True(t, got.NoRetryBackoff)
		require.Zero(t, got.LastLog)
	}
	require.True(t, f.send(asked{}, nil, 0), "a heartbeat")
	require.Equal(t, []string{"snapshot"}, f.server.state())
}

// NetworkTransport hands a heartbeat to another goroutine than the main one. So the
// server answers heartbeats while it takes entries and snapshots. They change nothing,
// and with -race nothing may be reported.
func TestRaft_BehindSnapshot_HeartbeatsMeanwhile(t *testing.T) {
	f := newAskedFollower(t, nil)
	stop := make(chan struct{})
	var senders sync.WaitGroup
	var refused atomic.Int64
	for range 4 {
		senders.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				answer := make(chan RPCResponse, 1)
				f.server.raft.processHeartbeat(RPC{RespChan: answer, Command: &AppendEntriesRequest{
					RPCHeader: RPCHeader{ProtocolVersion: 3, ID: []byte(f.leader.id), Addr: []byte(f.leader.addr)},
					Term:      f.term,
				}})
				if got := <-answer; !got.Response.(*AppendEntriesResponse).Success {
					refused.Add(1)
				}
			}
		})
	}
	for end := uint64(askedSnapIndex); end < askedSnapIndex+300; end += 10 {
		require.False(t, f.send(asked{end, 9}, askedRun(end+1, end+1, 9), 0), "an entry that proves the state wrong")
		require.False(t, f.send(asked{end, 3}, askedRun(end+1, end+1, 9), 0), "a heartbeat took the proof away")
		require.True(t, f.install(asked{end - 5, 3}))
		require.Equal(t, end-5, f.server.raft.getLastApplied(), "a heartbeat took the proof away")
		require.True(t, f.install(asked{end + 10, 3}))
	}
	close(stop)
	senders.Wait()
	require.Zero(t, refused.Load())
}

// The proof is about the entries of one leader. The next one can have the others.
func TestRaft_BehindSnapshot_ProofOfAnEarlierLeader(t *testing.T) {
	f := newAskedFollower(t, nil)
	require.False(t, f.send(asked{15, 3}, askedRun(16, 16, 9), 0))
	f.term = 10
	require.True(t, f.install(asked{15, 3}))
	require.Equal(t, []string{"snapshot"}, f.server.state(), "it went back for a leader that proved nothing")
	require.True(t, f.send(asked{20, 3}, askedRun(21, 21, 10), 21))
}

// The leader has another entry at the end of that state, and its snapshot ends
// there too.
func TestRaft_BehindSnapshot_StateThatNobodyHasOfTheSameLength(t *testing.T) {
	f := newAskedFollower(t, nil)
	require.False(t, f.send(asked{20, 2}, askedRun(21, 21, 9), 0))
	require.True(t, f.install(asked{20, 2}))
	require.True(t, f.send(asked{20, 2}, askedRun(21, 21, 9), 21))
	snaps, err := f.server.disk.List()
	require.NoError(t, err)
	require.Len(t, snaps, 1)
	require.Equal(t, asked{20, 2}, asked{snaps[0].Index, snaps[0].Term})
}

// The snapshot of that state cannot be deleted. The server does not answer until it
// is gone, so it neither follows nor leads with it on the disk.
func TestRaft_BehindSnapshot_StateThatNobodyHasStays(t *testing.T) {
	f := newAskedFollower(t, nil)
	f.server.disk.lock.Lock()
	f.server.disk.removeFails = 3
	f.server.disk.lock.Unlock()
	require.False(t, f.send(asked{15, 3}, askedRun(16, 16, 9), 0))
	require.True(t, f.install(asked{15, 3}))
	require.Equal(t, []string{"snapshot of the leader"}, f.server.state())
	require.Equal(t, []asked{{15, 3}}, f.snapshots())
}

// The server ends after each change that it makes while it goes back. It starts
// again each time, and follows.
func TestRaft_BehindSnapshot_EndsWhileItGoesBack(t *testing.T) {
	for _, last := range []asked{{15, 3}, {30, 2}} { // before the end of its state, and behind it
		whole := false
		for changes := 1; !whole && !t.Failed(); changes++ {
			require.Less(t, changes, 20)
			whole = true // also if the sub-test is filtered out
			t.Run(fmt.Sprintf("leader=%d/changes=%d", last.index, changes), func(t *testing.T) {
				f := newAskedDisk(t, askedRun(21, 22, 5))
				addSnapshot(t, f.server.disk, asked{18, 3}) // the store has as many as it keeps
				f.start()
				prove := func() {
					if last.index < askedSnapIndex { // behind it, a later snapshot needs no proof
						require.False(t, f.send(asked{15, 2}, askedRun(16, 16, 9), 0))
					}
				}
				f.server.disk.lock.Lock()
				f.server.disk.endsIn = changes
				f.server.disk.lock.Unlock()
				prove()
				answer := make(chan bool, 1)
				go func() {
					ok, _ := f.tryInstall(last)
					answer <- ok
				}()
				require.True(t, eventually(10*time.Second, func() bool { return len(answer) == 1 || f.server.disk.hasEnded() }))
				whole = !f.server.disk.hasEnded()
				f.cluster.stop(f.server)
				if ok := <-answer; whole {
					require.True(t, ok)
				}
				f.start()
				if got := f.snapshots(); got[0] != last {
					prove()
					require.True(t, f.install(last), "%s", f.server)
				}
				require.Equal(t, []asked{last}, f.snapshots())
				require.True(t, f.send(last, askedRun(last.index+1, last.index+2, 9), last.index+2), "%s", f.server)
				require.Equal(t, askedRun(last.index+1, last.index+2, 9), f.log())
			})
		}
	}
}

// The newest snapshot cannot be read, so the server starts with an older one.
// Nothing says that the newest one is wrong.
func TestRaft_BehindSnapshot_NewerOneThatCannotBeRead(t *testing.T) {
	f := newAskedDisk(t, nil)
	addSnapshot(t, f.server.disk, asked{10, 3})
	snaps, err := f.server.disk.List()
	require.NoError(t, err)
	state := filepath.Join(f.server.disk.snaps.path, snaps[0].ID, stateFilePath)
	right, err := os.ReadFile(state)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(state, []byte("other"), 0o600))
	f.start()
	require.True(t, f.install(asked{15, 3}))
	require.Equal(t, []string{"snapshot of the leader"}, f.server.state())
	require.NoError(t, os.WriteFile(state, right, 0o600))
	require.Equal(t, asked{20, 3}, f.snapshots()[0])
}

// The snapshots and the log of the follower are wrong, and the leader has all its
// entries from the first one on. They do not help, so it has to send a snapshot,
// and has to take one if it has none yet.
func TestRaft_BehindSnapshot_LeaderHasItsWholeLog(t *testing.T) {
	for _, entries := range []int{5, 200} { // 200 are more than one request holds
		for _, has := range []bool{true, false} {
			t.Run(fmt.Sprintf("entries=%d/snapshot=%t", entries, has), func(t *testing.T) {
				c := newFollowerCluster(t, 3, func(conf *Config) { conf.TrailingLogs, conf.SnapshotThreshold = 10240, 1<<40 })
				wrong := c.servers[0]
				c.start(c.servers...)
				c.mustWrite("before", entries)
				c.requireSame()
				for _, s := range c.servers {
					c.stop(s)
				}
				last, err := wrong.disk.LastIndex()
				require.NoError(t, err)
				term, err := wrong.disk.GetUint64(keyCurrentTerm)
				require.NoError(t, err)
				wrong.disk.ended = false
				addSnapshot(t, wrong.disk, asked{last + 1, term})

				c.start(c.others(wrong)...)
				c.mustWrite("after", 2)
				if has {
					for _, s := range c.others(wrong) {
						require.NoError(t, s.raft.Snapshot().Error())
					}
				}
				first, err := c.leader().disk.FirstIndex()
				require.NoError(t, err)
				require.Equal(t, uint64(1), first, "the leader does not have its whole log")
				c.start(wrong)
				require.Equal(t, []string{"snapshot"}, wrong.state())
				c.mustWrite("last", 1)
				c.requireSame()
			})
		}
	}
}

// playServer lets the test answer for a server that is down: entries with answer, and
// snapshots with a success. It returns the count of the snapshots.
func (c *followerCluster) playServer(s *followerServer, answer func(*AppendEntriesRequest) *AppendEntriesResponse) *atomic.Int64 {
	_, trans := NewInmemTransport(s.addr)
	snapshots := new(atomic.Int64)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			case rpc := <-trans.Consumer():
				switch req := rpc.Command.(type) {
				case *AppendEntriesRequest:
					if req.PrevLogEntry == 0 && len(req.Entries) == 0 { // a heartbeat
						rpc.Respond(&AppendEntriesResponse{Term: req.Term, Success: true}, nil)
						continue
					}
					rpc.Respond(answer(req), nil)
				case *InstallSnapshotRequest:
					_, _ = io.Copy(io.Discard, rpc.Reader)
					snapshots.Add(1)
					rpc.Respond(&InstallSnapshotResponse{Term: req.Term, Success: true}, nil)
				default:
					rpc.Respond(nil, errors.New("not asked here"))
				}
			}
		}
	})
	c.t.Cleanup(func() { close(done); wg.Wait() })
	for _, o := range c.others(s) {
		o.trans.Connect(s.addr, trans)
	}
	return snapshots
}

// A follower takes each snapshot and refuses all entries. The leader asks it again,
// but not without a pause.
func TestRaft_RefusalsWithAPause(t *testing.T) {
	c := newFollowerCluster(t, 3, func(conf *Config) { conf.TrailingLogs, conf.SnapshotThreshold = 0, 1<<40 })
	c.start(c.servers[:2]...)
	c.mustWrite("before", 3)
	for _, s := range c.servers[:2] {
		require.NoError(t, s.raft.Snapshot().Error())
	}
	var refused atomic.Int64
	snapshots := c.playServer(c.servers[2], func(req *AppendEntriesRequest) *AppendEntriesResponse {
		refused.Add(1)
		return &AppendEntriesResponse{Term: req.Term, NoRetryBackoff: true}
	})
	c.mustWrite("after", 3) // behind the snapshot, so there is something to send
	require.True(t, eventually(10*time.Second, func() bool { return snapshots.Load() > 2 }))
	before := refused.Load() + snapshots.Load()
	time.Sleep(time.Second)
	require.Less(t, refused.Load()+snapshots.Load()-before, int64(500))
}

// A follower refuses the first entry because its disk fails. It needs no snapshot.
func TestRaft_FirstEntryFailsOnTheDisk(t *testing.T) {
	c := newFollowerCluster(t, 3, func(conf *Config) { conf.TrailingLogs, conf.SnapshotThreshold = 10240, 1<<40 })
	c.start(c.servers[:2]...)
	c.mustWrite("before", 3)
	var refused atomic.Int64
	taken := make(chan struct{})
	snapshots := c.playServer(c.servers[2], func(req *AppendEntriesRequest) *AppendEntriesResponse {
		if req.PrevLogEntry == 0 && refused.Add(1) == 4 {
			close(taken)
		}
		return &AppendEntriesResponse{Term: req.Term, Success: refused.Load() > 3}
	})
	c.mustWrite("after", 1)
	select {
	case <-taken:
	case <-time.After(10 * time.Second):
		t.Fatal("the leader does not send its first entry again")
	}
	require.Zero(t, snapshots.Load())
}

// The servers were recovered by hand. One of them had entries that the others did
// not have, and the recovery took them into its state.
func TestRaft_BehindSnapshot_RecoveredWithMoreEntries(t *testing.T) {
	for _, times := range []int{1, 2} {
		t.Run(fmt.Sprintf("times=%d", times), func(t *testing.T) { recoveredWithMoreEntries(t, times) })
	}
}

func recoveredWithMoreEntries(t *testing.T, times int) {
	c := newFollowerCluster(t, 3, nil)
	c.start(c.servers...)
	c.mustWrite("before", 3)
	c.requireSame()
	more := c.leader()
	last := more.raft.getLastIndex()
	c.cutOff(more)
	for i := range 3 {
		more.raft.Apply([]byte(fmt.Sprintf("more %d", i)), 20*time.Millisecond)
	}
	require.True(t, eventually(10*time.Second, func() bool {
		index, _ := more.disk.LastIndex()
		return index >= last+3
	}), "%s", c)
	for range times {
		c.recover()
	}

	// The others agree without it.
	c.start(c.others(more)...)
	c.mustWrite("after", 1)
	c.start(more)
	c.mustWrite("with all", 1)
	c.requireSame()
	require.NotContains(t, more.state(), "more 0")

	// It does not come back, and no other server gets it.
	c.stop(more)
	c.start(more)
	require.NotContains(t, more.state(), "more 0")
}

// agreed holds what the state machines got at each index. All have to get the
// same, at each moment and not only at the end.
type agreed struct {
	lock  sync.Mutex
	at    map[uint64]string
	wrong []string
}

func (a *agreed) check(who string, l *Log, known bool) {
	a.lock.Lock()
	defer a.lock.Unlock()
	text := fmt.Sprintf("%s (term %d)", l.Data, l.Term)
	if old, ok := a.at[l.Index]; ok && old != text || !ok && known {
		a.wrong = append(a.wrong, fmt.Sprintf("%s has %s at %d, and not %q", who, text, l.Index, old))
	}
}

type agreedFSM struct {
	*MockFSM
	who string
	a   *agreed
}

func (f *agreedFSM) Apply(l *Log) any {
	f.a.check("the state of "+f.who, l, false)
	f.a.lock.Lock()
	f.a.at[l.Index] = fmt.Sprintf("%s (term %d)", l.Data, l.Term)
	f.a.lock.Unlock()
	return f.MockFSM.Apply(l)
}

// checkLog looks for entries that a server would send as committed, and that are
// not the ones of the state machines. At the end these have got all of them.
func (a *agreed) checkLog(s *followerServer, end bool) {
	if s.raft == nil {
		return
	}
	commit := s.raft.getCommitIndex()
	s.disk.lock.Lock()
	defer s.disk.lock.Unlock()
	for i, l := range s.disk.logs {
		if i <= commit && l.Type == LogCommand {
			a.check("the log of "+string(s.id), l, end)
		}
	}
}

// Leaders are lost with entries that nobody else gets. They come back when the
// others have cut their logs, get a snapshot, take their own, and lead, while
// other servers are far behind.
func TestRaft_BehindSnapshot_RandomLostLeaders(t *testing.T) {
	// If the log stays when a snapshot is installed, most of these fail.
	for _, seed := range []int64{1, 2, 3, 4, 5, 6, 7, 8} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			randomLostLeaders(t, seed)
		})
	}
}

func randomLostLeaders(t *testing.T, seed int64) {
	rnd := rand.New(rand.NewSource(seed))
	size := 3 + 2*rnd.Intn(2)
	keeps := []uint64{0, 2, 4, 8, 16, 10240}
	c := newFollowerCluster(t, size, func(conf *Config) {
		conf.TrailingLogs = keeps[rnd.Intn(len(keeps))]
		conf.MaxAppendEntries, conf.SnapshotThreshold = []int{2, 4, 64}[rnd.Intn(3)], 1<<40
	})
	a := &agreed{at: map[uint64]string{}}
	c.wrap = func(s *followerServer) FSM { return &agreedFSM{s.fsm, string(s.id), a} }
	c.start(c.servers...)

	var story, confirmed []string
	say := func(f string, v ...any) { story = append(story, fmt.Sprintf(f, v...)) }
	tell := func() string { return fmt.Sprintf("size %d\n%s%s", size, fmt.Sprint(story), c) }
	written := 0
	write := func(n int) {
		for range n {
			written++
			entry := fmt.Sprintf("w%d", written)
			if !c.write(300*time.Millisecond, entry) {
				say("%s not confirmed", entry)
				return
			}
			confirmed = append(confirmed, entry)
		}
	}
	up := func() (n int) {
		for _, s := range c.servers {
			if s.raft != nil && !s.cut {
				n++
			}
		}
		return n
	}
	keep := func(s *followerServer, n uint64) {
		rc := s.raft.ReloadableConfig()
		rc.TrailingLogs = n
		require.NoError(t, s.raft.ReloadConfig(rc))
	}
	lose := func(l *followerServer) {
		c.cutOff(l)
		n := 1 + rnd.Intn(8)
		for range n {
			written++
			l.raft.Apply([]byte(fmt.Sprintf("lost%d", written)), 20*time.Millisecond)
		}
		if rnd.Intn(2) == 0 {
			time.Sleep(5 * time.Millisecond)
			c.stop(l)
		}
		say("%s is lost with %d entries", l.id, n)
		eventually(1500*time.Millisecond, func() bool { return c.leader() != nil })
		write(1 + rnd.Intn(8))
	}
	comeBack := func(l *followerServer) {
		if behind := c.servers[rnd.Intn(size)]; behind != l && behind.raft != nil && up() > size/2+1 {
			c.cutOff(behind)
			say("%s cut off", behind.id)
		}
		for _, o := range c.others(l) {
			if o.raft != nil && !o.cut {
				keep(o, uint64(rnd.Intn(3)))
				_ = o.raft.Snapshot().Error()
			}
		}
		if l.raft == nil {
			c.start(l)
		}
		keep(l, 10240)
		if rnd.Intn(2) == 0 {
			l.disk.lock.Lock()
			l.disk.keep = 1 + rnd.Intn(12) // the last ones come after seconds
			l.disk.lock.Unlock()
			say("%s cannot delete", l.id)
		}
		l.cut = false
		c.connect()
		if rnd.Intn(4) == 0 {
			// It ends somewhere between the snapshot and its answer.
			time.Sleep(time.Duration(rnd.Intn(60)) * time.Millisecond)
			c.stop(l)
			c.start(l)
			say("%s ends and starts", l.id)
		}
		write(1 + rnd.Intn(6))
		eventually(time.Second, func() bool {
			n := c.leader()
			return n != nil && l.raft.getLastApplied() >= n.raft.getCommitIndex()
		})
		if rnd.Intn(3) > 0 {
			say("%s is back, snapshot: %v", l.id, l.raft.Snapshot().Error())
		}
		if n := c.leader(); n != nil && n != l {
			say("%s hands over to %s: %v", n.id, l.id, n.raft.LeadershipTransferToServer(l.id, l.addr).Error())
		}
	}
	for range 45 {
		s := c.servers[rnd.Intn(size)]
		switch op := rnd.Intn(24); {
		case op < 8:
			write(1 + rnd.Intn(6))
		case op < 11:
			if l := c.leader(); l != nil && up() > size/2 {
				lose(l)
				if rnd.Intn(2) == 0 {
					comeBack(l)
				}
			}
		case op < 13: // the others stay as they are
			if s.raft == nil {
				c.start(s)
				say("%s starts", s.id)
			} else if s.cut {
				s.cut = false
				c.connect()
				say("%s connected", s.id)
			}
		case op < 15 && s.raft != nil && up() > size/2+1:
			c.stop(s)
			say("%s ends", s.id)
		case op < 18 && s.raft != nil:
			say("%s snapshot: %v", s.id, s.raft.Snapshot().Error())
		case op < 20 && s.raft != nil:
			// A long one. Meanwhile the server can get the one of the leader.
			wait := time.Duration(rnd.Intn(300)) * time.Millisecond
			s.disk.lock.Lock()
			s.disk.hold = func() { time.Sleep(wait) }
			s.disk.lock.Unlock()
			_ = s.raft.Snapshot()
			say("%s begins a snapshot", s.id)
		case op < 22:
			if l := c.leader(); l != nil {
				say("%s hands over: %v", l.id, l.raft.LeadershipTransfer().Error())
			}
		case op < 23 && s.raft != nil:
			n := keeps[rnd.Intn(len(keeps))]
			keep(s, n)
			say("%s keeps %d", s.id, n)
		case op == 23:
			s.disk.lock.Lock()
			s.disk.failNext, s.disk.keep = rnd.Intn(6), rnd.Intn(3)
			say("the disk of %s fails: %d writes, %d deletions", s.id, s.disk.failNext, s.disk.keep)
			s.disk.lock.Unlock()
		}
		time.Sleep(time.Duration(rnd.Intn(50)) * time.Millisecond)
		a.checkLog(s, false)
	}
	for _, s := range c.servers {
		s.cut = false
		if s.raft == nil {
			c.start(s)
		}
	}
	c.connect()
	require.True(t, eventually(20*time.Second, func() bool { return c.write(5*time.Second, "last") }), "no write is possible: %s", tell())
	same := eventually(40*time.Second, func() bool {
		for _, s := range c.servers[1:] {
			if !slices.Equal(s.state(), c.servers[0].state()) {
				return false
			}
		}
		return true
	})
	for _, s := range c.servers {
		a.checkLog(s, true)
	}
	a.lock.Lock()
	defer a.lock.Unlock()
	require.Empty(t, a.wrong, tell())
	require.True(t, same, "the states differ: %s", tell())
	count := map[string]int{}
	for _, e := range c.servers[0].state() {
		count[e]++
	}
	for _, e := range confirmed {
		require.Equal(t, 1, count[e], "%s: %s", e, tell())
	}
}

// Ends, cuts, handovers, snapshots, faults of the disk and recoveries by hand in
// any order. At the end all servers live. Then a write has to succeed, the states
// have to be the same, and each confirmed write has to be there once.
func TestRaft_BehindSnapshot_Random(t *testing.T) {
	// Where a follower compares only with its log, a server stays behind with
	// most of these. Times differ, so a seed is not an exact repeat.
	for _, seed := range []int64{1062, 1116, 1338, 1534, 1623, 1708, 1806, 1993, 1086, 1219, 1594, 1735} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			randomFollowers(t, seed)
		})
	}
}

func randomFollowers(t *testing.T, seed int64) {
	rnd := rand.New(rand.NewSource(seed))
	size := 3 + 2*rnd.Intn(2)
	trailing := []uint64{0, 3, 10240}[rnd.Intn(3)]
	c := newFollowerCluster(t, size, func(conf *Config) {
		conf.TrailingLogs, conf.MaxAppendEntries, conf.SnapshotThreshold = trailing, 4, 1<<40
	})
	c.start(c.servers...)

	var story, confirmed []string
	say := func(f string, a ...any) { story = append(story, fmt.Sprintf(f, a...)) }
	tell := func() string {
		return fmt.Sprintf("size %d, %d entries stay\n%s%s", size, trailing, fmt.Sprint(story), c)
	}
	written := 0
	for range 40 {
		s := c.servers[rnd.Intn(size)]
		switch op := rnd.Intn(20); {
		case op < 7:
			for range 1 + rnd.Intn(8) {
				written++
				entry := fmt.Sprintf("w%d", written)
				if !c.write(300*time.Millisecond, entry) {
					say("%s not confirmed", entry)
					break
				}
				confirmed = append(confirmed, entry)
			}
		case op < 10 && s.raft != nil:
			say("%s ends", s.id)
			c.stop(s)
		case op < 13:
			for _, s := range c.servers {
				if s.raft == nil && rnd.Intn(3) > 0 {
					say("%s starts", s.id)
					c.start(s)
				}
			}
		case op < 14 && s.raft != nil:
			say("%s cut off", s.id)
			c.cutOff(s)
		case op < 15:
			for _, s := range c.servers {
				s.cut = false
			}
			c.connect()
			say("all connected")
		case op < 17 && s.raft != nil:
			say("%s snapshot: %v", s.id, s.raft.Snapshot().Error())
		case op < 18:
			s.disk.lock.Lock()
			s.disk.failNext = 1 + rnd.Intn(5)
			s.disk.lock.Unlock()
			say("the disk of %s fails", s.id)
		case op < 19:
			if l := c.leader(); l != nil {
				say("%s hands over: %v", l.id, l.raft.LeadershipTransfer().Error())
			}
		case rnd.Intn(3) == 0:
			c.recover()
			say("all recovered by hand:%s", c)
		}
		time.Sleep(time.Duration(rnd.Intn(60)) * time.Millisecond)
	}
	for _, s := range c.servers {
		s.cut = false
		if s.raft == nil {
			c.start(s)
		}
	}
	c.connect()
	require.True(t, eventually(20*time.Second, func() bool { return c.write(5*time.Second, "last") }), "no write is possible: %s", tell())
	// After some failed writes the leader waits up to 10 seconds for its next try.
	require.True(t, eventually(40*time.Second, func() bool {
		for _, s := range c.servers[1:] {
			if !slices.Equal(s.state(), c.servers[0].state()) {
				return false
			}
		}
		return true
	}), "the states differ: %s", tell())
	count := map[string]int{}
	for _, e := range c.servers[0].state() {
		count[e]++
	}
	for _, e := range confirmed {
		require.Equal(t, 1, count[e], "%s: %s", e, tell())
	}
}
