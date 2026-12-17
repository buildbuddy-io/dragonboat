package dragonboat

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"

	"github.com/lni/dragonboat/v4/config"
	"github.com/lni/dragonboat/v4/internal/logdb"
	"github.com/lni/dragonboat/v4/internal/rsm"
	"github.com/lni/dragonboat/v4/internal/server"
	"github.com/lni/dragonboat/v4/internal/tests"
	"github.com/lni/dragonboat/v4/internal/vfs"
	"github.com/lni/dragonboat/v4/raftio"
	pb "github.com/lni/dragonboat/v4/raftpb"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

// preTruncatedDiskStorage backs preTruncatedDiskSM across NodeHost restarts.
type preTruncatedDiskStorage struct {
	mu           sync.Mutex
	appliedIndex uint64
	kv           map[string]string
	recoverCount int
}

func newPreTruncatedDiskStorage(initialApplied uint64, initialKV map[string]string) *preTruncatedDiskStorage {
	kv := make(map[string]string, len(initialKV))
	maps.Copy(kv, initialKV)
	return &preTruncatedDiskStorage{
		appliedIndex: initialApplied,
		kv:           kv,
	}
}

func (s *preTruncatedDiskStorage) snapshot() (uint64, map[string]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]string, len(s.kv))
	maps.Copy(cp, s.kv)
	return s.appliedIndex, cp, s.recoverCount
}

type preTruncatedDiskSM struct {
	store *preTruncatedDiskStorage
}

type preTruncatedSnap struct {
	AppliedIndex uint64            `json:"applied_index"`
	KV           map[string]string `json:"kv"`
}

func (f *preTruncatedDiskSM) Open(stopc <-chan struct{}) (uint64, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return f.store.appliedIndex, nil
}

func (f *preTruncatedDiskSM) Update(ents []sm.Entry) ([]sm.Entry, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	for i := range ents {
		if ents[i].Index <= f.store.appliedIndex {
			panic("received already-applied entry")
		}
		var pair map[string]string
		if err := json.Unmarshal(ents[i].Cmd, &pair); err != nil {
			return nil, err
		}
		maps.Copy(f.store.kv, pair)
		f.store.appliedIndex = ents[i].Index
		ents[i].Result = sm.Result{Value: ents[i].Index}
	}
	return ents, nil
}

func (f *preTruncatedDiskSM) Lookup(query interface{}) (interface{}, error) {
	key := query.(string)
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return f.store.kv[key], nil
}

func (f *preTruncatedDiskSM) Sync() error {
	return nil
}

func (f *preTruncatedDiskSM) PrepareSnapshot() (interface{}, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	cp := make(map[string]string, len(f.store.kv))
	maps.Copy(cp, f.store.kv)
	return preTruncatedSnap{
		AppliedIndex: f.store.appliedIndex,
		KV:           cp,
	}, nil
}

func (f *preTruncatedDiskSM) SaveSnapshot(ctx interface{}, w io.Writer, stopc <-chan struct{}) error {
	snap := ctx.(preTruncatedSnap)
	return json.NewEncoder(w).Encode(snap)
}

func (f *preTruncatedDiskSM) RecoverFromSnapshot(r io.Reader, stopc <-chan struct{}) error {
	var snap preTruncatedSnap
	if err := json.NewDecoder(r).Decode(&snap); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.kv = snap.KV
	f.store.appliedIndex = snap.AppliedIndex
	f.store.recoverCount++
	return nil
}

func (f *preTruncatedDiskSM) Close() error {
	return nil
}

func TestInitialSnapshotIndexRejectedForInvalidSettings(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.GetTestFS()
	dir := fs.PathJoin(singleNodeHostTestDir, "pre_truncated_invalid")
	if err := fs.RemoveAll(dir); err != nil {
		t.Fatalf("failed to clean test dir: %v", err)
	}
	defer func() {
		if err := fs.RemoveAll(dir); err != nil {
			t.Fatalf("failed to remove test dir: %v", err)
		}
		reportLeakedFD(fs, t)
	}()

	nhc := config.NodeHostConfig{
		WALDir:              dir,
		NodeHostDir:         dir,
		RTTMillisecond:      getRTTMillisecond(fs, dir),
		RaftAddress:         nodeHostTestAddr1,
		SystemEventListener: &testSysEventListener{},
		Expert:              getTestExpertConfig(fs),
	}
	nh, err := NewNodeHost(nhc)
	if err != nil {
		t.Fatalf("failed to create NodeHost: %v", err)
	}
	defer nh.Close()

	peers := map[uint64]string{1: nodeHostTestAddr1}
	baseCfg := func() config.Config {
		return config.Config{
			ShardID:              100,
			ReplicaID:            1,
			ElectionRTT:          10,
			HeartbeatRTT:         1,
			InitialSnapshotIndex: 10,
		}
	}

	// Non-on-disk regular state machine must be rejected.
	if err := nh.StartReplica(peers, false, func(uint64, uint64) sm.IStateMachine {
		return &tests.NoOP{}
	}, baseCfg()); !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartReplica: expected ErrInvalidShardSettings, got %v", err)
	}

	// Non-on-disk concurrent state machine must be rejected.
	if err := nh.StartConcurrentReplica(peers, false, func(uint64, uint64) sm.IConcurrentStateMachine {
		return &tests.ConcurrentUpdate{}
	}, baseCfg()); !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartConcurrentReplica: expected ErrInvalidShardSettings, got %v", err)
	}

	// join=true with InitialSnapshotIndex > 0 must be rejected.
	if err := nh.StartOnDiskReplica(nil, true, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: newPreTruncatedDiskStorage(0, nil)}
	}, baseCfg()); !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartOnDiskReplica(join=true): expected ErrInvalidShardSettings, got %v", err)
	}

	// Non-voting / witness with InitialSnapshotIndex > 0 must be rejected.
	nvCfg := baseCfg()
	nvCfg.IsNonVoting = true
	if err := nh.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: newPreTruncatedDiskStorage(10, nil)}
	}, nvCfg); !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartOnDiskReplica(IsNonVoting): expected ErrInvalidShardSettings, got %v", err)
	}

	wCfg := baseCfg()
	wCfg.IsWitness = true
	if err := nh.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: newPreTruncatedDiskStorage(10, nil)}
	}, wCfg); !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartOnDiskReplica(IsWitness): expected ErrInvalidShardSettings, got %v", err)
	}
}

func TestPreTruncatedBootstrapStreamsInheritedDataToJoiningReplica(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.GetTestFS()
	dir := fs.PathJoin(singleNodeHostTestDir, "pre_truncated_3node")
	if err := fs.RemoveAll(dir); err != nil {
		t.Fatalf("failed to clean test dir: %v", err)
	}
	defer func() {
		if err := fs.RemoveAll(dir); err != nil {
			t.Fatalf("failed to remove test dir: %v", err)
		}
		reportLeakedFD(fs, t)
	}()

	const (
		shardID      uint64 = 42
		initialIndex uint64 = 2000
		addr1               = "localhost:26011"
		addr2               = "localhost:26012"
		addr3               = "localhost:26013"
		addr4               = "localhost:26014"
	)
	peers := map[uint64]string{
		1: addr1,
		2: addr2,
		3: addr3,
	}

	makeNH := func(name, addr string) *NodeHost {
		nhDir := fs.PathJoin(dir, name)
		nhc := config.NodeHostConfig{
			WALDir:              nhDir,
			NodeHostDir:         nhDir,
			RTTMillisecond:      getRTTMillisecond(fs, nhDir),
			RaftAddress:         addr,
			SystemEventListener: &testSysEventListener{},
			Expert:              getTestExpertConfig(fs),
		}
		nh, err := NewNodeHost(nhc)
		if err != nil {
			t.Fatalf("failed to create NodeHost %s: %v", name, err)
		}
		return nh
	}

	inherited := map[string]string{
		"inherited-1": "v1",
		"inherited-2": "v2",
	}
	store1 := newPreTruncatedDiskStorage(initialIndex, inherited)
	store2 := newPreTruncatedDiskStorage(initialIndex, inherited)
	store3 := newPreTruncatedDiskStorage(0, nil)
	store4 := newPreTruncatedDiskStorage(0, nil)

	nh1 := makeNH("nh1", addr1)
	nh2 := makeNH("nh2", addr2)
	nh3 := makeNH("nh3", addr3)
	nh4 := makeNH("nh4", addr4)
	closed := map[*NodeHost]bool{}
	closeNH := func(nh *NodeHost) {
		if !closed[nh] {
			closed[nh] = true
			nh.Close()
		}
	}
	defer func() {
		closeNH(nh1)
		closeNH(nh2)
		closeNH(nh3)
		closeNH(nh4)
	}()

	raftCfg := func(replicaID, initSnapIdx uint64) config.Config {
		return config.Config{
			ShardID:              shardID,
			ReplicaID:            replicaID,
			ElectionRTT:          5,
			HeartbeatRTT:         1,
			CheckQuorum:          true,
			PreVote:              true,
			OrderedConfigChange:  true,
			SnapshotEntries:      0, // disable automatic snapshots
			CompactionOverhead:   5,
			WaitReady:            true,
			InitialSnapshotIndex: initSnapIdx,
		}
	}

	// Start replicas 1 and 2 with pre-truncated bootstrap at index 2000 and
	// pre-populated inherited data (modeling LeftRange's StartShardHook).
	if err := nh1.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, initialIndex)); err != nil {
		t.Fatalf("nh1 StartOnDiskReplica failed: %v", err)
	}
	if err := nh2.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store2}
	}, raftCfg(2, initialIndex)); err != nil {
		t.Fatalf("nh2 StartOnDiskReplica failed: %v", err)
	}

	waitForLeaderToBeElected(t, nh1, shardID)
	waitForLeaderToBeElected(t, nh2, shardID)

	// Verify membership and pre-truncated log range (FirstIndex = 2001).
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	m, err := nh1.SyncGetShardMembership(ctx, shardID)
	cancel()
	if err != nil {
		t.Fatalf("SyncGetShardMembership failed: %v", err)
	}
	if m.ConfigChangeID != initialIndex {
		t.Fatalf("expected ConfigChangeID=%d, got %d", initialIndex, m.ConfigChangeID)
	}
	if len(m.Nodes) != 3 {
		t.Fatalf("expected 3 nodes in membership, got %v", m.Nodes)
	}
	n1, ok := nh1.getShard(shardID)
	if !ok {
		t.Fatalf("shard %d not found on nh1", shardID)
	}
	firstIdx, _ := n1.logReader.GetRange()
	if firstIdx != initialIndex+1 {
		t.Fatalf("expected FirstIndex=%d, got %d", initialIndex+1, firstIdx)
	}

	// Start lagging replica 3 empty with join=true (modeling janitor start)
	// BEFORE any post-split proposals or manual snapshots. Leader must stream
	// a full snapshot containing the inherited data.
	if err := nh3.StartOnDiskReplica(nil, true, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store3}
	}, raftCfg(3, 0)); err != nil {
		t.Fatalf("nh3 StartOnDiskReplica(join=true) failed: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		idx, kv, recCount := store3.snapshot()
		if recCount >= 1 && idx >= initialIndex && kv["inherited-1"] == "v1" && kv["inherited-2"] == "v2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nh3 did not recover inherited data via snapshot: idx=%d kv=%v recoverCount=%d", idx, kv, recCount)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Propose a post-split write and verify its Raft index is > initialIndex
	// and replicates to all 3 replicas.
	cmd, err := json.Marshal(map[string]string{"post": "v3"})
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	res, err := nh1.SyncPropose(ctx, nh1.GetNoOPSession(shardID), cmd)
	cancel()
	if err != nil {
		t.Fatalf("SyncPropose failed: %v", err)
	}
	if res.Value <= initialIndex {
		t.Fatalf("expected proposal applied index > %d, got %d", initialIndex, res.Value)
	}

	waitForKV := func(st *preTruncatedDiskStorage, want map[string]string) {
		t.Helper()
		dl := time.Now().Add(10 * time.Second)
		for {
			_, kv, _ := st.snapshot()
			if maps.Equal(kv, want) {
				return
			}
			if time.Now().After(dl) {
				t.Fatalf("timed out waiting for kv=%v, got %v", want, kv)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	wantAll := map[string]string{
		"inherited-1": "v1",
		"inherited-2": "v2",
		"post":        "v3",
	}
	waitForKV(store1, wantAll)
	waitForKV(store2, wantAll)
	waitForKV(store3, wantAll)

	// Perform a membership change (OrderedConfigChange=true) after
	// pre-truncated bootstrap, adding replica 4 and verifying it receives both
	// inherited and post-split data via streamed snapshot.
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	m, err = nh1.SyncGetShardMembership(ctx, shardID)
	cancel()
	if err != nil {
		t.Fatalf("SyncGetShardMembership before add failed: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	if err := nh1.SyncRequestAddReplica(ctx, shardID, 4, addr4, m.ConfigChangeID); err != nil {
		cancel()
		t.Fatalf("SyncRequestAddReplica(4) failed: %v", err)
	}
	cancel()
	if err := nh4.StartOnDiskReplica(nil, true, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store4}
	}, raftCfg(4, 0)); err != nil {
		t.Fatalf("nh4 StartOnDiskReplica(join=true) failed: %v", err)
	}
	waitForKV(store4, wantAll)
	if _, _, recCount := store4.snapshot(); recCount < 1 {
		t.Fatalf("expected nh4 to recover via snapshot, got recoverCount=%d", recCount)
	}

	// Restart nh1 (pre-truncated initial member) and nh3 (joined member) with
	// InitialSnapshotIndex=0 and initialMembers=nil (matching store startup).
	closeNH(nh1)
	closeNH(nh3)
	nh1 = makeNH("nh1", addr1)
	nh3 = makeNH("nh3", addr3)
	closed[nh1] = false
	closed[nh3] = false
	if err := nh1.StartOnDiskReplica(nil, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, 0)); err != nil {
		t.Fatalf("nh1 restart failed: %v", err)
	}
	if err := nh3.StartOnDiskReplica(nil, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store3}
	}, raftCfg(3, 0)); err != nil {
		t.Fatalf("nh3 restart failed: %v", err)
	}
	waitForLeaderToBeElected(t, nh1, shardID)
	waitForLeaderToBeElected(t, nh3, shardID)

	// Propose another write after restart and trigger a real snapshot + full
	// compaction to verify replacing the metadata-only dummy snapshot cleanly.
	cmd2, _ := json.Marshal(map[string]string{"after-restart": "v4"})
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	if _, err := nh1.SyncPropose(ctx, nh1.GetNoOPSession(shardID), cmd2); err != nil {
		cancel()
		t.Fatalf("SyncPropose after restart failed: %v", err)
	}
	cancel()

	wantAll["after-restart"] = "v4"
	waitForKV(store1, wantAll)
	waitForKV(store2, wantAll)
	waitForKV(store3, wantAll)
	waitForKV(store4, wantAll)

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	snapIdx, err := nh1.SyncRequestSnapshot(ctx, shardID, SnapshotOption{
		OverrideCompactionOverhead: true,
		CompactionOverhead:         0,
	})
	cancel()
	if err != nil {
		t.Fatalf("SyncRequestSnapshot failed: %v", err)
	}
	if snapIdx <= initialIndex {
		t.Fatalf("expected real snapshot index > %d, got %d", initialIndex, snapIdx)
	}

	// Restart nh1 after a real snapshot has replaced the dummy snapshot, and
	// verify it reopens cleanly and continues participating in proposals.
	closeNH(nh1)
	nh1 = makeNH("nh1", addr1)
	closed[nh1] = false
	if err := nh1.StartOnDiskReplica(nil, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, 0)); err != nil {
		t.Fatalf("nh1 restart after real snapshot failed: %v", err)
	}
	waitForLeaderToBeElected(t, nh1, shardID)

	cmd3, _ := json.Marshal(map[string]string{"after-real-snap": "v5"})
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	if _, err := nh1.SyncPropose(ctx, nh1.GetNoOPSession(shardID), cmd3); err != nil {
		cancel()
		t.Fatalf("SyncPropose after real snapshot restart failed: %v", err)
	}
	cancel()
	wantAll["after-real-snap"] = "v5"
	waitForKV(store1, wantAll)
	waitForKV(store2, wantAll)
	waitForKV(store3, wantAll)
	waitForKV(store4, wantAll)
}

func TestPreTruncatedBootstrapSurvivesRestartBeforeElection(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.GetTestFS()
	dir := fs.PathJoin(singleNodeHostTestDir, "pre_truncated_restart_before_election")
	if err := fs.RemoveAll(dir); err != nil {
		t.Fatalf("failed to clean test dir: %v", err)
	}
	defer func() {
		if err := fs.RemoveAll(dir); err != nil {
			t.Fatalf("failed to remove test dir: %v", err)
		}
		reportLeakedFD(fs, t)
	}()

	const (
		shardID      uint64 = 43
		initialIndex uint64 = 10
		addr1               = "localhost:26021"
		addr2               = "localhost:26022"
		addr3               = "localhost:26023"
	)
	peers := map[uint64]string{
		1: addr1,
		2: addr2,
		3: addr3,
	}

	makeNH := func(name, addr string) *NodeHost {
		nhDir := fs.PathJoin(dir, name)
		nhc := config.NodeHostConfig{
			WALDir:              nhDir,
			NodeHostDir:         nhDir,
			RTTMillisecond:      getRTTMillisecond(fs, nhDir),
			RaftAddress:         addr,
			SystemEventListener: &testSysEventListener{},
			Expert:              getTestExpertConfig(fs),
		}
		nh, err := NewNodeHost(nhc)
		if err != nil {
			t.Fatalf("failed to create NodeHost %s: %v", name, err)
		}
		return nh
	}

	raftCfg := func(replicaID, initSnapIdx uint64) config.Config {
		return config.Config{
			ShardID:              shardID,
			ReplicaID:            replicaID,
			ElectionRTT:          5,
			HeartbeatRTT:         1,
			CheckQuorum:          true,
			SnapshotEntries:      0,
			CompactionOverhead:   0,
			WaitReady:            true,
			InitialSnapshotIndex: initSnapIdx,
		}
	}

	inherited := map[string]string{"k": "v"}
	store1 := newPreTruncatedDiskStorage(initialIndex, inherited)
	store2 := newPreTruncatedDiskStorage(initialIndex, inherited)

	// Start nh1 alone (no quorum, no election) and immediately close it, then
	// restart with InitialSnapshotIndex=0 (as store startup does). It must
	// reopen from the seeded dummy snapshot at FirstIndex=11 rather than
	// falling back to 1..3 bootstrap entries.
	nh1 := makeNH("nh1", addr1)
	if err := nh1.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, initialIndex)); err != nil {
		nh1.Close()
		t.Fatalf("nh1 initial start failed: %v", err)
	}
	nh1.Close()

	nh1 = makeNH("nh1", addr1)
	defer nh1.Close()
	if err := nh1.StartOnDiskReplica(nil, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, 0)); err != nil {
		t.Fatalf("nh1 restart failed: %v", err)
	}
	n1, ok := nh1.getShard(shardID)
	if !ok {
		t.Fatalf("shard %d not found on restarted nh1", shardID)
	}
	if firstIdx, _ := n1.logReader.GetRange(); firstIdx != initialIndex+1 {
		t.Fatalf("expected FirstIndex=%d after restart, got %d", initialIndex+1, firstIdx)
	}

	// Bring up nh2 and verify quorum forms and proposals succeed cleanly.
	nh2 := makeNH("nh2", addr2)
	defer nh2.Close()
	if err := nh2.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store2}
	}, raftCfg(2, initialIndex)); err != nil {
		t.Fatalf("nh2 start failed: %v", err)
	}
	waitForLeaderToBeElected(t, nh1, shardID)
	waitForLeaderToBeElected(t, nh2, shardID)

	cmd, _ := json.Marshal(map[string]string{"k2": "v2"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	res, err := nh1.SyncPropose(ctx, nh1.GetNoOPSession(shardID), cmd)
	cancel()
	if err != nil {
		t.Fatalf("SyncPropose failed: %v", err)
	}
	if res.Value <= initialIndex {
		t.Fatalf("expected applied index > %d, got %d", initialIndex, res.Value)
	}
}

func TestPreTruncatedBootstrapCrashBeforeBootstrapInfo(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.GetTestFS()
	dir := fs.PathJoin(singleNodeHostTestDir, "pre_truncated_crash_before_bs")
	if err := fs.RemoveAll(dir); err != nil {
		t.Fatalf("failed to clean test dir: %v", err)
	}
	defer func() {
		if err := fs.RemoveAll(dir); err != nil {
			t.Fatalf("failed to remove test dir: %v", err)
		}
		reportLeakedFD(fs, t)
	}()

	const (
		shardID      uint64 = 44
		initialIndex uint64 = 2000
		orphanIndex  uint64 = 2500 // >= initialIndex to also exercise snapshot cache reset
		addr1               = "localhost:26031"
		addr2               = "localhost:26032"
		addr3               = "localhost:26033"
	)
	peers := map[uint64]string{
		1: addr1,
		2: addr2,
		3: addr3,
	}

	makeNH := func(name, addr string) *NodeHost {
		nhDir := fs.PathJoin(dir, name)
		nhc := config.NodeHostConfig{
			WALDir:              nhDir,
			NodeHostDir:         nhDir,
			RTTMillisecond:      getRTTMillisecond(fs, nhDir),
			RaftAddress:         addr,
			SystemEventListener: &testSysEventListener{},
			Expert:              getTestExpertConfig(fs),
		}
		nh, err := NewNodeHost(nhc)
		if err != nil {
			t.Fatalf("failed to create NodeHost %s: %v", name, err)
		}
		return nh
	}

	raftCfg := func(replicaID, initSnapIdx uint64) config.Config {
		return config.Config{
			ShardID:              shardID,
			ReplicaID:            replicaID,
			ElectionRTT:          5,
			HeartbeatRTT:         1,
			CheckQuorum:          true,
			PreVote:              true,
			OrderedConfigChange:  true,
			SnapshotEntries:      0,
			CompactionOverhead:   5,
			WaitReady:            true,
			InitialSnapshotIndex: initSnapIdx,
		}
	}

	inherited := map[string]string{
		"inherited-1": "v1",
		"inherited-2": "v2",
	}
	store1 := newPreTruncatedDiskStorage(initialIndex, inherited)
	store2 := newPreTruncatedDiskStorage(initialIndex, inherited)
	store3 := newPreTruncatedDiskStorage(0, nil)

	nh1 := makeNH("nh1", addr1)
	nh2 := makeNH("nh2", addr2)
	nh3 := makeNH("nh3", addr3)
	closed := map[*NodeHost]bool{}
	closeNH := func(nh *NodeHost) {
		if !closed[nh] {
			closed[nh] = true
			nh.Close()
		}
	}
	defer func() {
		closeNH(nh1)
		closeNH(nh2)
		closeNH(nh3)
	}()

	if err := nh1.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store1}
	}, raftCfg(1, initialIndex)); err != nil {
		t.Fatalf("nh1 start failed: %v", err)
	}
	if err := nh2.StartOnDiskReplica(peers, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store2}
	}, raftCfg(2, initialIndex)); err != nil {
		t.Fatalf("nh2 start failed: %v", err)
	}
	waitForLeaderToBeElected(t, nh1, shardID)
	waitForLeaderToBeElected(t, nh2, shardID)

	// Simulate a crash on nh3 after SaveSnapshots succeeded and before
	// SaveBootstrapInfo ran: an orphaned dummy snapshot exists in LogDB with no
	// bootstrap record.
	orphanSS := pb.Snapshot{
		ShardID:     shardID,
		Index:       orphanIndex,
		Term:        1,
		OnDiskIndex: orphanIndex,
		Dummy:       true,
		Type:        pb.OnDiskStateMachine,
		Membership: pb.Membership{
			ConfigChangeId: orphanIndex,
			Addresses:      peers,
		},
	}
	if err := nh3.mu.logdb.SaveSnapshots([]pb.Update{{
		ShardID:   shardID,
		ReplicaID: 3,
		Snapshot:  orphanSS,
	}}); err != nil {
		t.Fatalf("failed to write orphaned snapshot: %v", err)
	}
	if _, err := nh3.mu.logdb.GetBootstrapInfo(shardID, 3); !errors.Is(err, raftio.ErrNoBootstrapInfo) {
		t.Fatalf("expected ErrNoBootstrapInfo, got %v", err)
	}

	// Start replica 3 empty with join=true. bootstrapShard must clean up the
	// orphaned snapshot (and reset the logdb snapshot index cache) instead of
	// panicking on ss.OnDiskIndex > s.onDiskInitIndex, then recover via a
	// streamed snapshot at index < orphanIndex.
	if err := nh3.StartOnDiskReplica(nil, true, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store3}
	}, raftCfg(3, 0)); err != nil {
		t.Fatalf("nh3 StartOnDiskReplica(join=true) failed: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		idx, kv, recCount := store3.snapshot()
		if recCount >= 1 && idx >= initialIndex && kv["inherited-1"] == "v1" && kv["inherited-2"] == "v2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nh3 did not recover inherited data: idx=%d kv=%v recoverCount=%d", idx, kv, recCount)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Verify the streamed snapshot (index < orphanIndex) was persisted to LogDB
	// rather than silently skipped by the snapshot index cache, and that nh3
	// restarts cleanly.
	persistedSS, err := nh3.mu.logdb.GetSnapshot(shardID, 3)
	if err != nil {
		t.Fatalf("GetSnapshot failed: %v", err)
	}
	if pb.IsEmptySnapshot(persistedSS) || persistedSS.Index >= orphanIndex {
		t.Fatalf("expected persisted streamed snapshot with 0 < index < %d, got %+v", orphanIndex, persistedSS)
	}

	closeNH(nh3)
	nh3 = makeNH("nh3", addr3)
	closed[nh3] = false
	if err := nh3.StartOnDiskReplica(nil, false, func(uint64, uint64) sm.IOnDiskStateMachine {
		return &preTruncatedDiskSM{store: store3}
	}, raftCfg(3, 0)); err != nil {
		t.Fatalf("nh3 restart failed: %v", err)
	}
	waitForLeaderToBeElected(t, nh3, shardID)
}

func TestPreTruncatedBootstrapOpenIndexMismatchPanics(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := vfs.GetTestFS()
	dir := fs.PathJoin(singleNodeHostTestDir, "pre_truncated_open_mismatch")
	if err := fs.RemoveAll(dir); err != nil {
		t.Fatalf("failed to clean test dir: %v", err)
	}
	defer func() {
		if err := fs.RemoveAll(dir); err != nil {
			t.Fatalf("failed to remove test dir: %v", err)
		}
		reportLeakedFD(fs, t)
	}()

	const initialIndex uint64 = 10
	peers := map[uint64]string{1: nodeHostTestAddr1}

	runRecoverCase := func(t *testing.T, name string, shardID, openIndex, persistedLast uint64, restart bool, wantPanic bool) {
		t.Helper()
		nhDir := fs.PathJoin(dir, name)
		nhc := config.NodeHostConfig{
			WALDir:              nhDir,
			NodeHostDir:         nhDir,
			RTTMillisecond:      getRTTMillisecond(fs, nhDir),
			RaftAddress:         nodeHostTestAddr1,
			SystemEventListener: &testSysEventListener{},
			Expert:              getTestExpertConfig(fs),
		}
		nh, err := NewNodeHost(nhc)
		if err != nil {
			t.Fatalf("failed to create NodeHost: %v", err)
		}
		defer nh.Close()

		cfg := config.Config{
			ShardID:              shardID,
			ReplicaID:            1,
			ElectionRTT:          5,
			HeartbeatRTT:         1,
			InitialSnapshotIndex: initialIndex,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("cfg.Validate failed: %v", err)
		}
		bp, im, err := nh.bootstrapShard(peers, false, cfg, pb.OnDiskStateMachine)
		if err != nil {
			t.Fatalf("first bootstrapShard failed: %v", err)
		}
		if persistedLast > initialIndex {
			ents := make([]pb.Entry, 0, persistedLast-initialIndex)
			for i := initialIndex + 1; i <= persistedLast; i++ {
				ents = append(ents, pb.Entry{
					Index: i,
					Term:  1,
					Type:  pb.ApplicationEntry,
				})
			}
			if err := nh.mu.logdb.SaveRaftState([]pb.Update{{
				ShardID:       shardID,
				ReplicaID:     1,
				State:         pb.State{Term: 1, Commit: persistedLast},
				EntriesToSave: ents,
			}}, 1); err != nil {
				t.Fatalf("SaveRaftState failed: %v", err)
			}
		}
		if restart {
			// A subsequent bootstrap call represents a restart after the
			// bootstrap record already exists.
			bp, im, err = nh.bootstrapShard(nil, false, config.Config{
				ShardID:      shardID,
				ReplicaID:    1,
				ElectionRTT:  5,
				HeartbeatRTT: 1,
			}, pb.OnDiskStateMachine)
			if err != nil {
				t.Fatalf("restart bootstrapShard failed: %v", err)
			}
		}

		did := nh.nhConfig.GetDeploymentID()
		if err := nh.env.CreateSnapshotDir(did, shardID, 1); err != nil {
			t.Fatalf("CreateSnapshotDir failed: %v", err)
		}
		getSnapshotDir := func(cid, nid uint64) string {
			return nh.env.GetSnapshotDir(did, cid, nid)
		}
		logReader := logdb.NewLogReader(shardID, 1, nh.mu.logdb)
		ss := newSnapshotter(shardID, 1, getSnapshotDir, nh.mu.logdb, logReader, nh.fs)
		logReader.SetCompactor(ss)
		p := server.NewDoubleFixedPartitioner(nh.nhConfig.Expert.Engine.ExecShards,
			nh.nhConfig.Expert.LogDB.Shards)
		shard := p.GetPartitionID(shardID)

		st := newPreTruncatedDiskStorage(openIndex, nil)
		createSM := func(cid, nid uint64, done <-chan struct{}) rsm.IManagedStateMachine {
			return rsm.NewNativeSM(cfg,
				rsm.NewOnDiskStateMachine(&preTruncatedDiskSM{store: st}),
				done)
		}
		rn, err := newNode(bp,
			im,
			cfg,
			nh.nhConfig,
			createSM,
			ss,
			logReader,
			nh.engine,
			nh.events.leaderInfoQ,
			nh.transport.GetStreamSink,
			nh.msgHandler.HandleSnapshotStatus,
			nh.sendMessage,
			nh.nodes,
			nh.requestPools[1%requestPoolShards],
			nh.mu.logdb,
			nh.getLogDBMetrics(shard),
			nh.events.sys)
		if err != nil {
			t.Fatalf("newNode failed: %v", err)
		}

		var panicked bool
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_, err = rn.recover(rsm.Task{Recover: true, Initial: true, NewNode: rn.new})
		}()
		if panicked != wantPanic {
			t.Fatalf("case %s: panicked=%v, want %v (err=%v)", name, panicked, wantPanic, err)
		}
		if !wantPanic && err != nil {
			t.Fatalf("case %s: unexpected recover error: %v", name, err)
		}
	}

	runRecoverCase(t, "open_above_initial", 51, initialIndex+5, initialIndex, false, true)
	runRecoverCase(t, "open_below_initial", 52, 0, initialIndex, false, true)
	runRecoverCase(t, "open_exact_initial", 53, initialIndex, initialIndex, false, false)
	runRecoverCase(t, "restart_above_log", 54, initialIndex+5, initialIndex, true, true)
	runRecoverCase(t, "restart_with_persisted_entries", 55, initialIndex+5, initialIndex+5, true, false)
}
