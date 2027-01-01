// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testClusterOpts describes a cluster for startTestCluster.
type testClusterOpts struct {
	conf  *Config
	trans []Transport

	// logs, when set, wraps the log store of server i.
	logs func(i int, store *InmemStore) LogStore

	// seed, when set, writes to the stores of server i after the bootstrap
	// and before the server starts.
	seed func(i int, store *InmemStore)
}

// startTestCluster starts one server for each transport. Unlike MakeCluster it
// takes any transport and any log store.
func startTestCluster(t *testing.T, opts testClusterOpts) *cluster {
	t.Helper()
	c := &cluster{
		t:               t,
		conf:            opts.conf,
		observationCh:   make(chan Observation, 1024),
		longstopTimeout: 10 * time.Second,
		logger:          newTestLoggerWithPrefix(t, "cluster"),
		failedCh:        make(chan struct{}),
		startTime:       time.Now(),
	}
	var configuration Configuration
	for i, trans := range opts.trans {
		configuration.Servers = append(configuration.Servers, Server{
			ID:      ServerID(fmt.Sprintf("server-%d", i)),
			Address: trans.LocalAddr(),
		})
	}
	for i, trans := range opts.trans {
		store := NewInmemStore()
		var logs LogStore = store
		if opts.logs != nil {
			logs = opts.logs(i, store)
		}
		dir, snaps := FileSnapTest(t)
		c.dirs = append(c.dirs, dir)
		conf := *opts.conf
		conf.LocalID = configuration.Servers[i].ID
		conf.Logger = newTestLoggerWithPrefix(t, string(conf.LocalID))
		require.NoError(t, BootstrapCluster(&conf, store, store, snaps, trans, configuration))
		if opts.seed != nil {
			opts.seed(i, store)
		}
		fsm := &MockFSM{}
		r, err := NewRaft(&conf, fsm, logs, store, snaps, trans)
		require.NoError(t, err)
		r.RegisterObserver(NewObserver(c.observationCh, false, nil))
		c.rafts = append(c.rafts, r)
		c.fsms = append(c.fsms, fsm)
		c.stores = append(c.stores, store)
	}
	return c
}

// shutdownWithin stops all servers and fails the test when one does not stop.
// cluster.Close would end the whole test process then.
func shutdownWithin(t *testing.T, c *cluster, limit time.Duration) {
	t.Helper()
	defer func() {
		for _, dir := range c.dirs {
			_ = os.RemoveAll(dir)
		}
	}()
	deadline := time.After(limit)
	for _, r := range c.rafts {
		done := make(chan error, 1)
		go func() { done <- r.Shutdown().Error() }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-deadline:
			t.Fatalf("%s does not stop", r.localID)
		}
	}
}

// faultyStore is a log store with writes that can be slow and can fail.
type faultyStore struct {
	LogStore

	mu         sync.Mutex
	delay      time.Duration // of every StoreLogs
	hang       time.Duration // of the next StoreLogs only
	failStores int           // so many of the next StoreLogs fail

	failAfterDelete bool   // the StoreLogs after the next DeleteRange fails
	failDelete      bool   // the next DeleteRange fails
	deleteTail      uint64 // and deletes so many entries at the end before
	beforeDelete    func() // called by the next DeleteRange
}

func (s *faultyStore) set(change func(s *faultyStore)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s)
}

// pending reports whether a fault that was ordered has not happened yet.
func (s *faultyStore) pending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failStores > 0 || s.hang > 0 || s.failAfterDelete || s.failDelete
}

func (s *faultyStore) StoreLogs(logs []*Log) error {
	s.mu.Lock()
	delay := s.delay + s.hang
	s.hang = 0
	fail := s.failStores > 0
	if fail {
		s.failStores--
	}
	s.mu.Unlock()

	time.Sleep(delay)
	if fail {
		return errors.New("injected failure of StoreLogs")
	}
	return s.LogStore.StoreLogs(logs)
}

func (s *faultyStore) DeleteRange(min, max uint64) error {
	s.mu.Lock()
	before := s.beforeDelete
	s.beforeDelete = nil
	fail, tail := s.failDelete, s.deleteTail
	s.failDelete = false
	if s.failAfterDelete {
		s.failAfterDelete = false
		s.failStores = 1
	}
	s.mu.Unlock()

	if before != nil {
		before()
	}
	if fail {
		if tail > 0 {
			if err := s.LogStore.DeleteRange(max-tail+1, max); err != nil {
				return err
			}
		}
		return errors.New("injected failure of DeleteRange")
	}
	return s.LogStore.DeleteRange(min, max)
}

// TestRaft_PipelineReplicate_FollowerCatchesUp gives a follower that gets its
// entries through a pipeline one bad answer after the other, while the leader
// has a steady flow of writes. After each of them the follower must catch up,
// and at the end every server must stop.
func TestRaft_PipelineReplicate_FollowerCatchesUp(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration // of the transport
		rounds  int
		fault   func(s *faultyStore)
	}{
		{
			// The answer comes, and it says that the entries were not taken.
			name:    "store fails once",
			timeout: 5 * time.Second,
			rounds:  10,
			fault:   func(s *faultyStore) { s.failStores = 1 },
		},
		{
			// No answer comes on the connection until the timeout is over. The
			// heartbeats have a connection of their own and go on. The network
			// transport closes the connection then, which stops the sender too.
			name:    "silent past the timeout",
			timeout: 100 * time.Millisecond,
			rounds:  5,
			fault:   func(s *faultyStore) { s.hang = 250 * time.Millisecond },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf := inmemConfig(t)
			conf.HeartbeatTimeout = 500 * time.Millisecond
			conf.ElectionTimeout = 500 * time.Millisecond
			conf.LeaderLeaseTimeout = 500 * time.Millisecond

			var trans []Transport
			for range 3 {
				tr, err := NewTCPTransport("127.0.0.1:0", nil, 3, tc.timeout, io.Discard)
				require.NoError(t, err)
				defer func() { _ = tr.Close() }()
				trans = append(trans, tr)
			}
			stores := make([]*faultyStore, len(trans))
			c := startTestCluster(t, testClusterOpts{
				conf:  conf,
				trans: trans,
				logs: func(i int, store *InmemStore) LogStore {
					stores[i] = &faultyStore{LogStore: store}
					return stores[i]
				},
			})
			defer shutdownWithin(t, c, 10*time.Second)

			leader := c.Leader()
			slow := 0
			if c.rafts[slow] == leader {
				slow = 1
			}
			follower, store := c.rafts[slow], stores[slow]
			store.set(func(s *faultyStore) { s.delay = 2 * time.Millisecond })

			for round := range tc.rounds {
				store.set(tc.fault)
				var last ApplyFuture
				for start := time.Now(); store.pending() || time.Since(start) < 50*time.Millisecond; {
					if time.Since(start) > 5*time.Second {
						t.Fatalf("round %d: the follower gets no entries", round)
					}
					last = leader.Apply([]byte("x"), 0)
					time.Sleep(500 * time.Microsecond)
				}
				require.NoError(t, last.Error())
				require.Eventuallyf(t, func() bool { return follower.AppliedIndex() >= last.Index() },
					5*time.Second, 5*time.Millisecond, "round %d: the follower does not catch up", round)
			}
			require.Equal(t, Leader, leader.State(), "the test needs one leader all the time")
		})
	}
}

// blockedPipeline is a pipeline whose AppendEntries waits until Close, as the
// one of the network transport does when nobody takes the answers any more.
type blockedPipeline struct {
	answer   AppendFuture
	consumer chan AppendFuture
	closed   chan struct{}
}

func (p *blockedPipeline) AppendEntries(*AppendEntriesRequest, *AppendEntriesResponse) (AppendFuture, error) {
	p.consumer <- p.answer
	<-p.closed
	return nil, ErrPipelineShutdown
}

func (p *blockedPipeline) Consumer() <-chan AppendFuture { return p.consumer }

func (p *blockedPipeline) Close() error {
	close(p.closed)
	return nil
}

// pipelineTransport is a transport that hands out one given pipeline.
type pipelineTransport struct {
	*InmemTransport
	pipeline AppendPipeline
}

func (p *pipelineTransport) AppendEntriesPipeline(ServerID, ServerAddress) (AppendPipeline, error) {
	return p.pipeline, nil
}

// TestRaft_PipelineReplicate_EndsWithDecoder checks that a sender that waits in
// AppendEntries gets free when the decoder ends, for every reason it can end, and
// that only an answer counts as a contact with the follower.
func TestRaft_PipelineReplicate_EndsWithDecoder(t *testing.T) {
	cases := []struct {
		name string
		resp AppendEntriesResponse
		err  error

		contact bool
	}{
		{name: "refused", resp: AppendEntriesResponse{Term: 1}, contact: true},
		{name: "failed", err: errors.New("i/o timeout")},
		{name: "newer term", resp: AppendEntriesResponse{Term: 2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			future := &appendFuture{start: time.Now(), args: &AppendEntriesRequest{Term: 1}, resp: &tc.resp}
			future.init()
			future.respond(tc.err)
			pipeline := &blockedPipeline{
				answer:   future,
				consumer: make(chan AppendFuture),
				closed:   make(chan struct{}),
			}
			_, inmem := NewInmemTransport("")
			trans := &pipelineTransport{InmemTransport: inmem, pipeline: pipeline}

			conf := inmemConfig(t)
			conf.LocalID = "leader"
			conf.skipStartup = true
			store := NewInmemStore()
			r, err := NewRaft(conf, &MockFSM{}, store, store, NewInmemSnapshotStore(), trans)
			require.NoError(t, err)

			s := &followerReplication{
				peer:        Server{ID: "follower", Address: "follower"},
				currentTerm: 1,
				nextIndex:   1,
				stopCh:      make(chan uint64, 1),
				triggerCh:   make(chan struct{}, 1),
				stepDown:    make(chan struct{}, 1),
			}
			done := make(chan error, 1)
			go func() { done <- r.pipelineReplicate(s) }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("the sender waits for ever")
			}
			require.Equal(t, tc.contact, !s.LastContact().IsZero())
		})
	}
}

// The kinds of requests that heldTransport tells apart.
const (
	heldHeartbeat = iota
	heldAppend
	heldPipeline
	heldKinds
)

// heldTransport delivers every request at once, and can hold the answers back.
type heldTransport struct {
	*InmemTransport
	usePipeline bool

	mu    sync.Mutex
	gates [heldKinds]chan struct{} // closed when the answers may go on
	held  [heldKinds]atomic.Int32  // answers that arrived at a closed gate
}

func newHeldTransport(usePipeline bool) *heldTransport {
	_, inmem := NewInmemTransport("")
	h := &heldTransport{InmemTransport: inmem, usePipeline: usePipeline}
	for kind := range h.gates {
		h.gates[kind] = make(chan struct{})
		close(h.gates[kind])
	}
	return h
}

// hold keeps back the answers of a kind from now on.
func (h *heldTransport) hold(kind int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gates[kind] = make(chan struct{})
}

// release lets the answers of a kind go, those held and all later ones.
func (h *heldTransport) release(kind int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.gates[kind]:
	default:
		close(h.gates[kind])
	}
}

func (h *heldTransport) wait(kind int) {
	h.mu.Lock()
	gate := h.gates[kind]
	h.mu.Unlock()
	select {
	case <-gate:
	default:
		h.held[kind].Add(1)
		<-gate
	}
}

func (h *heldTransport) AppendEntries(id ServerID, target ServerAddress, args *AppendEntriesRequest, resp *AppendEntriesResponse) error {
	kind := heldAppend
	if args.PrevLogEntry == 0 && args.LeaderCommitIndex == 0 && len(args.Entries) == 0 {
		kind = heldHeartbeat
	}
	err := h.InmemTransport.AppendEntries(id, target, args, resp)
	h.wait(kind)
	return err
}

func (h *heldTransport) AppendEntriesPipeline(id ServerID, target ServerAddress) (AppendPipeline, error) {
	if !h.usePipeline {
		return nil, ErrPipelineReplicationNotSupported
	}
	p, err := h.InmemTransport.AppendEntriesPipeline(id, target)
	if err != nil {
		return nil, err
	}
	held := &heldPipelineConn{AppendPipeline: p, consumer: make(chan AppendFuture), closed: make(chan struct{})}
	go func() {
		for {
			select {
			case future := <-p.Consumer():
				h.wait(heldPipeline)
				select {
				case held.consumer <- future:
				case <-held.closed:
					return
				}
			case <-held.closed:
				return
			}
		}
	}()
	return held, nil
}

type heldPipelineConn struct {
	AppendPipeline
	consumer chan AppendFuture
	closed   chan struct{}
}

func (p *heldPipelineConn) Consumer() <-chan AppendFuture { return p.consumer }

func (p *heldPipelineConn) Close() error {
	close(p.closed)
	return p.AppendPipeline.Close()
}

// startHeldCluster starts three servers with timeouts far longer than the test,
// so that nothing happens by itself, and makes the first one the leader. Its
// transport is returned.
func startHeldCluster(t *testing.T, usePipeline bool) (*cluster, *heldTransport) {
	t.Helper()
	conf := inmemConfig(t)
	conf.HeartbeatTimeout = 30 * time.Second // a heartbeat every 3 to 6 seconds
	conf.ElectionTimeout = 30 * time.Second
	conf.LeaderLeaseTimeout = 30 * time.Second

	var trans []Transport
	for range 3 {
		trans = append(trans, newHeldTransport(usePipeline))
	}
	for _, from := range trans {
		for _, to := range trans {
			if from != to {
				from.(*heldTransport).Connect(to.LocalAddr(), to.(*heldTransport).InmemTransport)
			}
		}
	}
	c := startTestCluster(t, testClusterOpts{conf: conf, trans: trans})
	electNow(t, c, 0, 1)
	require.NoError(t, c.rafts[0].Apply([]byte("first"), time.Second).Error())
	return c, trans[0].(*heldTransport)
}

// electNow makes a server leader without waiting for a timeout. Another server
// sends it the request of a leadership transfer.
func electNow(t *testing.T, c *cluster, candidate, sender int) {
	t.Helper()
	r := c.rafts[candidate]
	require.NoError(t, c.rafts[sender].trans.TimeoutNow(r.localID, r.localAddr,
		&TimeoutNowRequest{RPCHeader: c.rafts[sender].getRPCHeader()}, &TimeoutNowResponse{}))
	require.Eventually(t, func() bool { return r.State() == Leader }, 5*time.Second, time.Millisecond)
}

// verifyRegistered starts a VerifyLeader and returns when the leader has
// registered it with its followers. The result comes on the channel.
func verifyRegistered(t *testing.T, r *Raft) <-chan error {
	t.Helper()
	future := r.VerifyLeader()
	// The main thread has taken it when the channel is empty, and is done with
	// it when it answers the next request.
	require.Eventually(t, func() bool { return len(r.verifyCh) == 0 }, 5*time.Second, time.Millisecond)
	require.NoError(t, r.GetConfiguration().Error())
	result := make(chan error, 1)
	go func() { result <- future.Error() }()
	return result
}

// TestRaft_VerifyLeader_OldAnswer holds the answers to a leader back while the
// others elect a new one, which commits a write. A VerifyLeader that begins
// after that must not succeed with the old answers.
func TestRaft_VerifyLeader_OldAnswer(t *testing.T) {
	cases := []struct {
		name string
		kind int
	}{
		{name: "heartbeat", kind: heldHeartbeat},
		{name: "append", kind: heldAppend},
		{name: "pipeline", kind: heldPipeline},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, trans := startHeldCluster(t, tc.kind == heldPipeline)
			defer shutdownWithin(t, c, 10*time.Second)
			defer func() {
				for kind := range heldKinds {
					trans.release(kind)
				}
			}()
			old, next := c.rafts[0], c.rafts[1]

			// Both followers have answered, and the leader does not know yet.
			// This VerifyLeader is only there to cause heartbeats.
			for kind := range heldKinds {
				trans.hold(kind)
			}
			_ = verifyRegistered(t, old)
			require.Eventually(t, func() bool {
				return trans.held[heldHeartbeat].Load() >= 2 && trans.held[tc.kind].Load() >= 2
			}, 5*time.Second, time.Millisecond)

			for _, r := range c.rafts[1:] {
				r.trans.(*heldTransport).Disconnect(old.localAddr)
			}
			electNow(t, c, 1, 2)
			require.NoError(t, next.Apply([]byte("unknown to the old leader"), time.Second).Error())
			require.Equal(t, Leader, old.State(), "the old leader must not know of the new one")

			// Only the answers of the tested kind arrive at first.
			result := verifyRegistered(t, old)
			trans.release(tc.kind)
			select {
			case err := <-result:
				require.Error(t, err, "an answer from before the election confirmed the old leader")
				return
			case <-time.After(200 * time.Millisecond):
			}
			trans.release(heldHeartbeat)
			select {
			case err := <-result:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("VerifyLeader waits for ever")
			}
		})
	}
}

// TestRaft_VerifyLeader_DuringHeartbeat checks that a VerifyLeader that begins
// while a heartbeat is on its way is confirmed by one sent directly after it,
// and does not wait for the regular one some seconds later.
func TestRaft_VerifyLeader_DuringHeartbeat(t *testing.T) {
	c, trans := startHeldCluster(t, false)
	defer shutdownWithin(t, c, 10*time.Second)
	defer func() {
		for kind := range heldKinds {
			trans.release(kind)
		}
	}()
	leader := c.rafts[0]

	// Only heartbeats can confirm in this test.
	trans.hold(heldAppend)
	trans.hold(heldHeartbeat)
	require.Eventually(t, func() bool { return trans.held[heldAppend].Load() >= 2 }, 5*time.Second, time.Millisecond)
	first := verifyRegistered(t, leader)
	require.Eventually(t, func() bool { return trans.held[heldHeartbeat].Load() >= 2 }, 5*time.Second, time.Millisecond)
	second := verifyRegistered(t, leader)

	trans.release(heldHeartbeat)
	limit := time.After(1500 * time.Millisecond)
	for _, result := range []<-chan error{first, second, verifyRegistered(t, leader)} {
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-limit:
			t.Fatal("VerifyLeader waits for the regular heartbeat")
		}
	}
}

// TestRaft_VerifyLeader_Nonvoter checks that only voters confirm the leader, as the
// quorum is one of the voters, and that every server can say that there is a newer one.
func TestRaft_VerifyLeader_Nonvoter(t *testing.T) {
	setup := func(t *testing.T, leader ServerSuffrage, others ...Server) *Raft {
		_, trans := NewInmemTransport("")
		conf := inmemConfig(t)
		conf.LocalID = "leader"
		conf.skipStartup = true
		store := NewInmemStore()
		r, err := NewRaft(conf, &MockFSM{}, store, store, NewInmemSnapshotStore(), trans)
		require.NoError(t, err)
		r.setCurrentTerm(1)
		servers := append([]Server{{ID: "leader", Suffrage: leader}}, others...)
		r.setLatestConfiguration(Configuration{Servers: servers}, 1)
		r.setupLeaderState()
		for _, peer := range others {
			r.leaderState.replState[peer.ID] = &followerReplication{
				peer:     peer,
				notify:   make(map[*verifyFuture]notifyEntry),
				notifyCh: make(chan struct{}, 1),
			}
		}
		return r
	}
	verify := func(r *Raft) *verifyFuture {
		v := &verifyFuture{}
		v.init()
		r.verifyLeader(v)
		return v
	}
	confirm := func(r *Raft, id ServerID) {
		s := r.leaderState.replState[id]
		s.notifyLeader(s.notifyMark())
	}
	voter, nonvoter := Server{ID: "b"}, Server{ID: "n", Suffrage: Nonvoter}

	t.Run("does not confirm", func(t *testing.T) {
		r := setup(t, Voter, voter, Server{ID: "c"}, nonvoter)
		v := verify(r)
		confirm(r, "n")
		require.Empty(t, r.verifyCh)
		confirm(r, "b")
		require.Len(t, r.verifyCh, 1)
		require.Same(t, v, <-r.verifyCh)
		require.GreaterOrEqual(t, v.votes, v.quorumSize)
	})
	t.Run("says that there is a newer leader", func(t *testing.T) {
		r := setup(t, Voter, voter, Server{ID: "c"}, nonvoter)
		v := verify(r)
		r.leaderState.replState["n"].notifyNotLeader()
		require.Len(t, r.verifyCh, 1)
		require.Same(t, v, <-r.verifyCh)
		require.Less(t, v.votes, v.quorumSize)
	})
	t.Run("a leader that lost its vote", func(t *testing.T) {
		r := setup(t, Nonvoter, voter)
		v := verify(r)
		require.False(t, v.responded)
		confirm(r, "b")
		require.Len(t, r.verifyCh, 1)
		require.Same(t, v, <-r.verifyCh)
		require.GreaterOrEqual(t, v.votes, v.quorumSize)
	})
}

// snapshotTransport calls a function while a snapshot is on its way.
type snapshotTransport struct {
	*InmemTransport
	during func()
}

func (s *snapshotTransport) InstallSnapshot(_ ServerID, _ ServerAddress, args *InstallSnapshotRequest, resp *InstallSnapshotResponse, _ io.Reader) error {
	s.during()
	*resp = InstallSnapshotResponse{Term: args.Term, Success: true}
	return nil
}

// TestRaft_VerifyLeader_Snapshot checks that the answer to a snapshot confirms
// only the VerifyLeader calls from before the transfer, which can take minutes.
func TestRaft_VerifyLeader_Snapshot(t *testing.T) {
	_, inmem := NewInmemTransport("")
	trans := &snapshotTransport{InmemTransport: inmem}
	conf := inmemConfig(t)
	conf.LocalID = "leader"
	conf.skipStartup = true
	store, snaps := NewInmemStore(), NewInmemSnapshotStore()
	r, err := NewRaft(conf, &MockFSM{}, store, store, snaps, trans)
	require.NoError(t, err)
	r.setCurrentTerm(1)
	r.setLatestConfiguration(Configuration{Servers: []Server{{ID: "leader"}, {ID: "b"}, {ID: "c"}}}, 1)
	r.setupLeaderState()
	s := &followerReplication{
		peer:        Server{ID: "b"},
		commitment:  r.leaderState.commitment,
		currentTerm: 1,
		notify:      make(map[*verifyFuture]notifyEntry),
		notifyCh:    make(chan struct{}, 1),
		stepDown:    r.leaderState.stepDown,
	}
	r.leaderState.replState["b"] = s
	sink, err := snaps.Create(SnapshotVersionMax, 10, 1, r.configurations.latest, 1, trans)
	require.NoError(t, err)
	require.NoError(t, sink.Close())

	before, during := &verifyFuture{}, &verifyFuture{}
	before.init()
	during.init()
	r.verifyLeader(before)
	trans.during = func() { r.verifyLeader(during) }

	stop, err := r.sendLatestSnapshot(s)
	require.NoError(t, err)
	require.False(t, stop)
	require.Len(t, r.verifyCh, 1, "calls that were confirmed")
	require.Same(t, before, <-r.verifyCh)
}

// closedPipeline takes no request.
type closedPipeline struct{ AppendPipeline }

func (closedPipeline) AppendEntries(*AppendEntriesRequest, *AppendEntriesResponse) (AppendFuture, error) {
	return nil, ErrTransportShutdown
}

// The main thread changes the address of a server while the replication to that server
// runs. Each use of the address has to hold the lock. Only a run with -race can fail.
func TestReplication_NewAddressMeanwhile(t *testing.T) {
	c := MakeCluster(1, t, nil)
	defer c.Close()
	r := c.Leader()

	for name, use := range map[string]func(*followerReplication){
		"confirmed entries": func(s *followerReplication) {
			updateLastAppended(s, &AppendEntriesRequest{Entries: []*Log{{Index: 1}}}, 0)
		},
		"newer term": r.handleStaleTerm,
		"lost pipeline": func(s *followerReplication) {
			next := uint64(1)
			r.pipelineSend(s, closedPipeline{}, new(sync.Map), &next, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			peer := Server{Suffrage: Voter, ID: "other", Address: "before"}
			s := &followerReplication{
				peer:       peer,
				commitment: newCommitment(make(chan struct{}, 1), Configuration{Servers: []Server{peer}}, 1),
				notify:     map[*verifyFuture]notifyEntry{},
				stepDown:   make(chan struct{}, 1),
			}
			var wg sync.WaitGroup
			wg.Go(func() { use(s) })
			wg.Go(func() {
				s.peerLock.Lock()
				defer s.peerLock.Unlock()
				s.peer.Address = "after"
			})
			wg.Wait()
		})
	}
}

// A server that comes back with another address gets the entries there.
func TestRaft_NewAddressWhileEntriesAreSent(t *testing.T) {
	c := MakeCluster(3, t, nil)
	defer c.Close()
	leader := c.Leader()
	follower := c.Followers()[0]
	addresses := []ServerAddress{follower.localAddr, "another address"}
	for _, trans := range c.trans {
		trans.(LoopbackTransport).Connect(addresses[1], follower.trans)
	}

	stop := make(chan struct{})
	applied := 0
	var wg sync.WaitGroup
	wg.Go(func() {
		for ; ; applied++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := leader.Apply([]byte("entry"), 0).Error(); err != nil {
				t.Errorf("entry %d: %v", applied, err)
				return
			}
		}
	})
	for i := range 20 {
		if err := leader.AddVoter(follower.localID, addresses[(i+1)%2], 0, 0).Error(); err != nil {
			t.Errorf("change %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	c.WaitForReplication(applied)
}

// An error with a snapshot makes the next pause longer, also if the server first refuses
// an entry each time. An entry that it takes ends all pauses.
func TestReplication_Pauses(t *testing.T) {
	c := MakeCluster(1, t, nil)
	defer c.Close()
	r := c.Leader()
	require.NoError(t, r.Apply([]byte("entry"), 0).Error())
	last := r.getLastIndex()
	peer := Server{Suffrage: Voter, ID: "other", Address: "other"}
	s := &followerReplication{
		currentTerm: r.getCurrentTerm(),
		nextIndex:   1,
		peer:        peer,
		commitment:  newCommitment(make(chan struct{}, 1), Configuration{Servers: []Server{peer}}, 1),
		notify:      map[*verifyFuture]notifyEntry{},
		snapshots:   3,
	}
	_, trans := NewInmemTransport(peer.Address)
	r.trans.(LoopbackTransport).Connect(peer.Address, trans)
	// replicate sends the first entry. The server gives these answers.
	replicate := func(answers ...func(RPC)) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, answer := range answers {
				answer(<-trans.Consumer())
			}
		}()
		atomic.StoreUint64(&s.nextIndex, 1)
		require.False(t, r.replicateTo(s, last))
		<-done
	}
	replicate(func(rpc RPC) { rpc.Respond(&AppendEntriesResponse{Term: s.currentTerm, Success: true}, nil) })
	require.Zero(t, s.snapshots)

	needsSnapshot := func(rpc RPC) { rpc.Respond(&AppendEntriesResponse{Term: s.currentTerm, NoRetryBackoff: true}, nil) }
	noSpace := func(rpc RPC) { rpc.Respond(nil, errors.New("no space")) }
	for want := uint64(1); want <= 4; want++ {
		replicate(needsSnapshot, noSpace)
		require.Equal(t, want, s.failures)
	}

	// The leader does not have the entry, and the server is not there.
	require.NoError(t, r.logs.DeleteRange(1, 1))
	r.trans.(LoopbackTransport).Disconnect(peer.Address)
	replicate()
	require.Equal(t, uint64(5), s.failures)
}
