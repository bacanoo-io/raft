// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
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
// AppendEntries gets free when the decoder ends, for every reason it can end.
func TestRaft_PipelineReplicate_EndsWithDecoder(t *testing.T) {
	cases := []struct {
		name string
		resp AppendEntriesResponse
		err  error
	}{
		{name: "refused", resp: AppendEntriesResponse{Term: 1}},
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
		})
	}
}
