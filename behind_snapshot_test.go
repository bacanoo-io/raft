// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"sync"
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

	lock     sync.Mutex
	logs     map[uint64]*Log
	ended    bool
	failNext int    // so many writes into the log fail
	unread   uint64 // the entry at this index cannot be read
	keep     int    // so many deletions fail, and leave a half of the range
	noGaps   bool   // the log cannot have a gap
}

func (d *followerDisk) IsMonotonic() bool { return d.noGaps }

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
	defer d.lock.Unlock()
	if d.ended {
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
	if d.ended {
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

func (d *followerDisk) Create(version SnapshotVersion, index, term uint64, configuration Configuration,
	configurationIndex uint64, trans Transport) (SnapshotSink, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.ended {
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
		s.disk.ended, s.disk.failNext, s.disk.keep = false, 0, 0
		s.disk.lock.Unlock()
		s.fsm = &MockFSM{}
		_, s.trans = NewInmemTransportWithTimeout(s.addr, 500*time.Millisecond)
		s.cut = false
		fsm := FSM(s.fsm)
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
	f := &askedFollower{t: t, cluster: c, server: c.servers[0], leader: c.servers[1]}
	disk := f.server.disk
	require.NoError(t, disk.DeleteRange(1, 1))
	for _, e := range log {
		disk.logs[e.index] = e.entry()
	}
	_, f.trans = NewInmemTransport(f.leader.addr)
	sink, err := disk.Create(1, askedSnapIndex, askedSnapTerm, c.configuration(), 1, f.trans)
	require.NoError(t, err)
	require.NoError(t, codec.NewEncoder(sink, &codec.MsgpackHandle{}).Encode([][]byte{[]byte("snapshot")}))
	require.NoError(t, sink.Close())
	return f
}

func (f *askedFollower) send(prev asked, entries []asked, commit uint64) bool {
	f.t.Helper()
	req := &AppendEntriesRequest{
		RPCHeader:         RPCHeader{ProtocolVersion: 3, ID: []byte(f.leader.id), Addr: []byte(f.leader.addr)},
		Term:              9,
		PrevLogEntry:      prev.index,
		PrevLogTerm:       prev.term,
		LeaderCommitIndex: commit,
	}
	for _, e := range entries {
		req.Entries = append(req.Entries, e.entry())
	}
	var resp AppendEntriesResponse
	require.NoError(f.t, f.trans.AppendEntries(f.server.id, f.server.addr, req, &resp))
	return resp.Success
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
		Term:               9,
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
		{"a gap behind the snapshot", askedRun(21, 24, 3), asked{15, 3}, nil, asked{15, 3}},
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

// Ends, cuts, handovers, snapshots and faults of the disk in any order. At the
// end all servers live. Then a write has to succeed, the states have to be the
// same, and each confirmed write has to be there once.
func TestRaft_BehindSnapshot_Random(t *testing.T) {
	// Where a follower compares only with its log, a server stays behind with
	// most of these. Times differ, so a seed is not an exact repeat.
	for _, seed := range []int64{1062, 1116, 1338, 1534, 1623, 1708, 1806, 1993, 1088, 1219, 1594, 1735} {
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
