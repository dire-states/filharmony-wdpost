package wdpost

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/filecoin-project/go-bitfield"
	"github.com/filecoin-project/go-state-types/abi"
	"github.com/filecoin-project/go-state-types/builtin/v19/miner"
	"github.com/filecoin-project/go-state-types/dline"

	"github.com/dire-states/filharmony-common/actors"
	"github.com/dire-states/filharmony-common/chain"
	"github.com/dire-states/filharmony-common/lotus"
	"github.com/dire-states/filharmony-common/testchain"
)

// fakeTasks writes stand-ins for fm-wpost (one proof) and fm-check (every
// sector provable) into a bin dir.
func fakeTasks(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	for name, script := range map[string]string{
		"fm-wpost": `cat >/dev/null; echo '{"ok":true,"proofs":[{"post_proof":10,"proof":"AAAA"}]}'`,
		"fm-check": `cat >/dev/null; echo '{"ok":true,"sectors":[{"sector_number":9,"ok":true}]}'`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return bin
}

func newTestDaemon(t *testing.T, f *testchain.Fake) *Daemon {
	t.Helper()
	dir := t.TempDir()
	cfg := &Config{
		StateDir:       dir,
		EnabledAtStart: new(true),
		Storage:        StorageConfig{SectorsDirs: []string{filepath.Join(dir, "sectors")}, BinDir: fakeTasks(t), ParamsDir: dir, ParentsDir: dir},
		maxFee:         abi.NewTokenAmount(1e17).Int,
	}
	ch := &chain.Chain{Node: f.Client(), Network: testchain.Network, Version: testchain.Version, WaitTimeout: 10 * time.Second, Confidence: 1, Now: time.Now, Methods: Methods}
	ch.SetActor(f.Miner)
	f.Override["StateMinerInfo"] = func([]json.RawMessage) (any, *lotus.RPCError) {
		return map[string]any{"Worker": testchain.Worker, "Owner": testchain.Worker, "WindowPoStProofType": abi.RegisteredPoStProof_StackedDrgWindow2KiBV1_1, "SectorSize": 2048}, nil
	}
	d, err := New(cfg, ch)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	return d
}

// deadlineAt is deadline idx of a period that opened so that idx opened at open.
func deadlineAt(idx uint64, open, cur abi.ChainEpoch) *dline.Info {
	periodStart := open - abi.ChainEpoch(idx)*miner.WPoStChallengeWindow
	return dline.NewInfo(periodStart, idx, cur, miner.WPoStPeriodDeadlines, miner.WPoStProvingPeriod, miner.WPoStChallengeWindow, miner.WPoStChallengeLookback, miner.FaultDeclarationCutoff)
}

func activeSector(f *testchain.Fake, n abi.SectorNumber) {
	f.Active[n] = &miner.SectorOnChainInfo{SectorNumber: n, SealProof: abi.RegisteredSealProof_StackedDrg2KiBV1_1, SealedCID: testchain.CommR("sealed")}
}

func TestDeadline(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	open := abi.ChainEpoch(3000)

	f.Lock()
	activeSector(f, 4)
	f.Partitions[3] = []lotus.Partition{testchain.LivePartition(4)}
	// Too early in the deadline (under 4 epochs old): nothing is submitted.
	f.Height = open + 1
	f.DI = deadlineAt(3, open, f.Height)
	ts := f.Head()
	f.Unlock()
	if rec, err := d.HandleDeadline(ctx, &ts, false); err != nil || rec != nil {
		t.Fatalf("early: %+v %v", rec, err)
	}

	// The head is hours old, as when the chain catches up after a pause: the
	// proof is still submitted.
	f.Lock()
	f.Height = open + 10
	f.DI = deadlineAt(3, open, f.Height)
	f.HeadAge = 10 * time.Hour
	di := *f.DI
	ts = f.Head()
	f.Unlock()
	rec, err := d.HandleDeadline(ctx, &ts, false)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Outcome != "submitted" || rec.Proven != 1 {
		t.Fatalf("wpost: %+v", rec)
	}
	m := f.LastPushed()
	var wp miner.SubmitWindowedPoStParams
	if err := wp.UnmarshalCBOR(bytes.NewReader(m.Params)); err != nil {
		t.Fatal(err)
	}
	if m.Method != actors.MethodSubmitWindowedPoSt || m.To != f.Miner || m.From.String() != testchain.Worker ||
		wp.Deadline != di.Index || wp.ChainCommitEpoch != di.Challenge || len(wp.Proofs) != 1 || len(wp.Partitions) != 1 {
		t.Fatalf("wpost message: %+v %+v", m, wp)
	}
	pushed := f.NumPushed()
	if again, _ := d.HandleDeadline(ctx, &ts, false); again.Outcome != "submitted" || f.NumPushed() != pushed {
		t.Fatal("deadline proven twice")
	}
	if got := d.Recent(1); len(got) != 1 || got[0].Key != rec.Key {
		t.Fatalf("recent: %+v", got)
	}

	// A restarted daemon on the same state dir doesn't submit again.
	d.Close()
	d2, err := New(d.cfg, d.ch)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if again, _ := d2.HandleDeadline(ctx, &ts, false); again.Outcome != "submitted" || f.NumPushed() != pushed {
		t.Fatal("deadline proven again after a restart")
	}
}

// Faults two deadlines ahead of an empty deadline are declared recovered: the
// old daemon only did this after proving a deadline that held sectors.
func TestRecoveriesAfterEmptyDeadline(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	open := abi.ChainEpoch(3000)

	f.Lock()
	activeSector(f, 9)
	faulty := bitfield.NewFromSet([]uint64{9})
	f.Partitions[5] = []lotus.Partition{{AllSectors: faulty, LiveSectors: faulty, ActiveSectors: bitfield.New(), FaultySectors: faulty, RecoveringSectors: bitfield.New()}}
	f.Height = open + 1 // deadline 3 is empty and still too young to prove
	f.DI = deadlineAt(3, open, f.Height)
	ts := f.Head()
	f.Unlock()
	if _, err := d.HandleDeadline(ctx, &ts, false); err != nil {
		t.Fatal(err)
	}
	if f.NumPushed() != 1 {
		t.Fatalf("pushed %d messages, want 1 recovery", f.NumPushed())
	}
	m := f.LastPushed()
	var p miner.DeclareFaultsRecoveredParams
	if err := p.UnmarshalCBOR(bytes.NewReader(m.Params)); err != nil {
		t.Fatal(err)
	}
	if m.Method != actors.MethodDeclareFaultsRecovered || len(p.Recoveries) != 1 || p.Recoveries[0].Deadline != 5 {
		t.Fatalf("recovery: %+v %+v", m, p)
	}
	if n, _ := p.Recoveries[0].Sectors.Count(); n != 1 {
		t.Fatal("recovered sector count")
	}
	// Once per deadline.
	f.SetHeight(open + 2)
	f.Lock()
	ts = f.Head()
	f.Unlock()
	if _, err := d.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 1 {
		t.Fatalf("recoveries declared twice: %v", err)
	}
}

func TestSecondInstanceRefused(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	if _, err := New(d.cfg, d.ch); err == nil {
		t.Fatal("second daemon on the same state dir")
	}
}

func TestPauseResume(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	s := d.Server("tok")
	ctx := context.Background()
	if _, err := s.Call(ctx, "pause", []byte(`{"reason":"maintenance"}`)); err != nil {
		t.Fatal(err)
	}
	st := s.Status(ctx)
	if st.Healthy || d.Status().Enabled || d.Status().Switch.PausedReason != "maintenance" {
		t.Fatalf("paused: %+v", st)
	}
	// The status detail names the sectors dirs as resolved paths.
	detail, _ := json.Marshal(st.Detail)
	var got struct {
		SectorsDirs []string `json:"sectors_dirs"`
	}
	if err := json.Unmarshal(detail, &got); err != nil || len(got.SectorsDirs) != 1 || got.SectorsDirs[0] != d.cfg.Storage.SectorsDirs[0] || !filepath.IsAbs(got.SectorsDirs[0]) {
		t.Fatalf("sectors_dirs in the status detail: %s (%v)", detail, err)
	}
	if _, err := s.Call(ctx, "resume", nil); err != nil || !d.Status().Enabled {
		t.Fatal("resume")
	}
}

func TestExampleConfigLoads(t *testing.T) {
	dir := t.TempDir()
	data, err := os.ReadFile(filepath.Join(testchain.RepoRoot(t), "conf", "wdpost.example.toml"))
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "wdpost.toml")
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StateDir != filepath.Join(dir, "state") || cfg.Control.TokenFile != filepath.Join(dir, "../../run/tokens/wdpost") || cfg.Name != "host1" || !*cfg.EnabledAtStart || cfg.maxFee == nil {
		t.Fatalf("%+v", cfg)
	}
}

// provable puts sector 4 in deadline 3, open at 3000, and returns a head 10
// epochs into it.
func provable(f *testchain.Fake) lotus.TipSet {
	f.Lock()
	defer f.Unlock()
	activeSector(f, 4)
	f.Partitions[3] = []lotus.Partition{testchain.LivePartition(4)}
	f.Height = 3010
	f.DI = deadlineAt(3, 3000, f.Height)
	return f.Head()
}

func headAt(f *testchain.Fake, idx uint64, open, h abi.ChainEpoch) lotus.TipSet {
	f.Lock()
	defer f.Unlock()
	f.Height = h
	f.DI = deadlineAt(idx, open, h)
	return f.Head()
}

// A message that hasn't landed is waited for on later heads, not sent again;
// one the node lost is.
func TestPendingMessage(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	ts := provable(f)
	f.Lock()
	f.Hold = true
	f.Unlock()

	rec, err := d.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "pending" || f.NumPushed() != 1 {
		t.Fatalf("first head: %+v %v", rec, err)
	}
	first := f.LastCID()
	ts = headAt(f, 3, 3000, 3011)
	if rec, _ := d.HandleDeadline(ctx, &ts, false); rec.Outcome != "pending" || f.NumPushed() != 1 {
		t.Fatalf("still in the pool: %+v, %d pushed", rec, f.NumPushed())
	}
	// Not even a manual run sends a second proof next to a pending one.
	if rec, _ := d.HandleDeadline(ctx, &ts, true); rec.Outcome != "pending" || f.NumPushed() != 1 {
		t.Fatalf("manual run with a pending message: %+v, %d pushed", rec, f.NumPushed())
	}

	f.Drop(first)
	ts = headAt(f, 3, 3000, 3012)
	if rec, _ := d.HandleDeadline(ctx, &ts, false); rec.Outcome != "pending" || f.NumPushed() != 2 {
		t.Fatalf("after the message was lost: %+v, %d pushed", rec, f.NumPushed())
	}
	f.Land(f.LastCID())
	ts = headAt(f, 3, 3000, 3013)
	rec, _ = d.HandleDeadline(ctx, &ts, false)
	if rec.Outcome != "submitted" || rec.Proven != 1 || rec.Message.Nonce != 1 || f.NumPushed() != 2 {
		t.Fatalf("landed: %+v", rec)
	}
}

// A message still pending when its deadline is over ends as missed, or as
// submitted if it landed in time after all.
func TestPendingMessageAfterClose(t *testing.T) {
	for _, landed := range []bool{false, true} {
		f := testchain.New(t)
		d := newTestDaemon(t, f)
		ctx := context.Background()
		ts := provable(f)
		f.Lock()
		f.Hold = true
		f.Unlock()
		if rec, _ := d.HandleDeadline(ctx, &ts, false); rec.Outcome != "pending" {
			t.Fatalf("%+v", rec)
		}
		if landed {
			f.Land(f.LastCID())
		}
		ts = headAt(f, 4, 3060, 3061)
		if _, err := d.HandleDeadline(ctx, &ts, false); err != nil {
			t.Fatal(err)
		}
		want := map[bool]string{false: "missed", true: "submitted"}[landed]
		if got := d.recorded("2820/3"); got == nil || got.Outcome != want {
			t.Fatalf("landed=%v: %+v", landed, got)
		}
	}
}

// A proof the chain rejects is sent again once, not on every head.
func TestOnChainFailureIsNotRepeated(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	ts := provable(f)
	f.Lock()
	f.ExitCode = 16
	f.Unlock()
	for h := abi.ChainEpoch(3010); h < 3020; h++ {
		ts = headAt(f, 3, 3000, h)
		rec, _ := d.HandleDeadline(ctx, &ts, false)
		if rec.Outcome != "failed" {
			t.Fatalf("height %d: %+v", h, rec)
		}
	}
	if f.NumPushed() != maxChainFailures {
		t.Fatalf("pushed %d proofs, want %d", f.NumPushed(), maxChainFailures)
	}
}

// A proof that hangs is stopped when the deadline is over, so the daemon is
// free for the deadlines after it.
func TestHungProofIsStopped(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	if err := os.WriteFile(filepath.Join(d.cfg.Storage.BinDir, "fm-wpost"), []byte("#!/bin/sh\ncat >/dev/null\nsleep 60\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.Lock()
	f.Override["StateGetNetworkParams"] = func([]json.RawMessage) (any, *lotus.RPCError) {
		return lotus.NetworkParams{NetworkName: f.Network, BlockDelaySecs: 1}, nil
	}
	f.Unlock()
	provable(f)
	ts := headAt(f, 3, 3000, 3057) // three epochs, so three seconds, left
	start := time.Now()
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err == nil || rec.Outcome != "failed" || f.NumPushed() != 0 || time.Since(start) > 20*time.Second {
		t.Fatalf("%+v %v after %s", rec, err, time.Since(start))
	}
}

// The manual trigger doesn't run next to a run in flight, and doesn't prove a
// deadline that is on chain already.
func TestTrigger(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	s := d.Server("tok")
	ctx := context.Background()
	provable(f)
	if !d.acquire() {
		t.Fatal("acquire")
	}
	if _, err := s.Call(ctx, "trigger", nil); err == nil || f.NumPushed() != 0 {
		t.Fatalf("trigger during a run: %v", err)
	}
	d.busy.Store(false)
	if _, err := s.Call(ctx, "trigger", nil); err != nil || f.NumPushed() != 1 {
		t.Fatalf("trigger: %v, %d pushed", err, f.NumPushed())
	}
	if out, err := s.Call(ctx, "trigger", nil); err != nil || f.NumPushed() != 1 || out.(*Record).Outcome != "submitted" {
		t.Fatalf("second trigger: %+v %v, %d pushed", out, err, f.NumPushed())
	}
	if d.busy.Load() {
		t.Fatal("trigger left the daemon busy")
	}
}

// A recovery declaration that fails on chain is tried again, a limited number
// of times, instead of counting as done.
func TestFailedRecoveryIsRetried(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	f.Lock()
	activeSector(f, 9)
	faulty := bitfield.NewFromSet([]uint64{9})
	f.Partitions[5] = []lotus.Partition{{AllSectors: faulty, LiveSectors: faulty, ActiveSectors: bitfield.New(), FaultySectors: faulty, RecoveringSectors: bitfield.New()}}
	f.ExitCode = 16
	f.Unlock()
	for h := abi.ChainEpoch(3001); h < 3010; h++ {
		ts := headAt(f, 3, 3000, h)
		if _, err := d.HandleDeadline(ctx, &ts, false); err != nil {
			t.Fatal(err)
		}
	}
	if f.NumPushed() != maxChainFailures {
		t.Fatalf("pushed %d declarations, want %d", f.NumPushed(), maxChainFailures)
	}
}

// Past the fault cutoff of the deadline two ahead a declaration can't land in
// time any more and isn't sent.
func TestNoRecoveryPastTheCutoff(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	f.Lock()
	activeSector(f, 9)
	faulty := bitfield.NewFromSet([]uint64{9})
	f.Partitions[5] = []lotus.Partition{{AllSectors: faulty, LiveSectors: faulty, ActiveSectors: bitfield.New(), FaultySectors: faulty, RecoveringSectors: bitfield.New()}}
	f.Unlock()
	ts := headAt(f, 3, 3000, 3000+2*miner.WPoStChallengeWindow-miner.FaultDeclarationCutoff)
	if _, err := d.HandleDeadline(context.Background(), &ts, false); err != nil || f.NumPushed() != 0 {
		t.Fatalf("%v, %d pushed", err, f.NumPushed())
	}
}

// A sector upgraded with data (the chain has a sector key for it) is proven
// from its update replica; a CC sector from its sealed file.
func TestUpgradedSectorProvenFromUpdate(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	wpost := filepath.Join(d.cfg.Storage.BinDir, "fm-wpost")
	script := "#!/bin/sh\ncat > \"$0.req\"; echo '{\"ok\":true,\"proofs\":[{\"post_proof\":10,\"proof\":\"AAAA\"}]}'\n"
	if err := os.WriteFile(wpost, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	open := abi.ChainEpoch(3000)
	f.Lock()
	activeSector(f, 4)
	activeSector(f, 5)
	key := testchain.CommR("key")
	f.Active[5].SectorKeyCID, f.Active[5].SealedCID = &key, testchain.CommR("updated")
	f.Partitions[3] = []lotus.Partition{testchain.LivePartition(4, 5)}
	f.Height = open + 10
	f.DI = deadlineAt(3, open, f.Height)
	ts := f.Head()
	f.Unlock()
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err != nil || rec.Outcome != "submitted" || rec.Proven != 2 {
		t.Fatalf("wpost: %+v %v", rec, err)
	}
	raw, err := os.ReadFile(wpost + ".req")
	if err != nil {
		t.Fatal(err)
	}
	var req struct {
		Sectors []struct {
			SectorNumber uint64 `json:"sector_number"`
			CacheDir     string `json:"cache_dir"`
			SealedPath   string `json:"sealed_path"`
		} `json:"sectors"`
	}
	if err := json.Unmarshal(raw, &req); err != nil || len(req.Sectors) != 2 {
		t.Fatalf("request: %s %v", raw, err)
	}
	for _, s := range req.Sectors {
		replica, cache := "sealed", "cache"
		if s.SectorNumber == 5 {
			replica, cache = "update", "update-cache"
		}
		if filepath.Base(s.SealedPath) != replica || filepath.Base(s.CacheDir) != cache {
			t.Fatalf("sector %d proven from %s with %s", s.SectorNumber, s.SealedPath, s.CacheDir)
		}
	}
}
