package wdpost

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filecoin-project/go-bitfield"
	"github.com/filecoin-project/go-state-types/abi"
	"github.com/filecoin-project/go-state-types/builtin/v19/miner"
	"github.com/ipfs/go-cid"

	"github.com/dire-states/filharmony-common/actors"
	"github.com/dire-states/filharmony-common/lotus"
	"github.com/dire-states/filharmony-common/store"
	"github.com/dire-states/filharmony-common/testchain"
)

// filterSectors makes the fake's StateMinerSectors honour its sector filter,
// as the node does: a deadline with several partitions needs it.
func filterSectors(f *testchain.Fake) {
	f.Lock()
	defer f.Unlock()
	f.Override["StateMinerSectors"] = func(p []json.RawMessage) (any, *lotus.RPCError) {
		var filter *bitfield.BitField
		_ = json.Unmarshal(p[1], &filter)
		out := []*miner.SectorOnChainInfo{}
		for n, si := range f.Active {
			if filter != nil {
				if in, _ := filter.IsSet(uint64(n)); !in {
					continue
				}
			}
			out = append(out, si)
		}
		slices.SortFunc(out, func(a, b *miner.SectorOnChainInfo) int { return int(a.SectorNumber) - int(b.SectorNumber) })
		return out, nil
	}
}

// partitioned puts sectors 0..n-1 in deadline 3 (open at 3000), two per
// partition as with 512 MiB sectors, and returns a head 10 epochs into it.
func partitioned(f *testchain.Fake, n uint64) lotus.TipSet {
	filterSectors(f)
	f.Lock()
	defer f.Unlock()
	var parts []lotus.Partition
	for s := uint64(0); s < n; s += 2 {
		in := []uint64{s}
		if s+1 < n {
			in = append(in, s+1)
		}
		for _, x := range in {
			activeSector(f, abi.SectorNumber(x))
		}
		parts = append(parts, testchain.LivePartition(in...))
	}
	f.Partitions[3] = parts
	f.Height = 3010
	f.DI = deadlineAt(3, 3000, f.Height)
	return f.Head()
}

// pushedPoSts decodes every SubmitWindowedPoSt pushed so far.
func pushedPoSts(t *testing.T, f *testchain.Fake) []miner.SubmitWindowedPoStParams {
	t.Helper()
	f.Lock()
	defer f.Unlock()
	var out []miner.SubmitWindowedPoStParams
	for _, m := range f.Pushed {
		if m.Method != actors.MethodSubmitWindowedPoSt {
			continue
		}
		var p miner.SubmitWindowedPoStParams
		if err := p.UnmarshalCBOR(bytes.NewReader(m.Params)); err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

func partitionsOf(p miner.SubmitWindowedPoStParams) []uint64 {
	var out []uint64
	for _, part := range p.Partitions {
		out = append(out, part.Index)
	}
	return out
}

// The chain takes at most PoStedPartitionsMax partitions per message: a
// deadline with more is proven in several, and all of it ends up on chain.
func TestPartitionBatches(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ts := partitioned(f, 13) // 7 partitions
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Outcome != "submitted" || rec.Proven != 13 {
		t.Fatalf("record: %+v", rec)
	}
	posts := pushedPoSts(t, f)
	if len(posts) != 3 {
		t.Fatalf("%d messages, want 3", len(posts))
	}
	for i, want := range [][]uint64{{0, 1, 2}, {3, 4, 5}, {6}} {
		if got := partitionsOf(posts[i]); !slices.Equal(got, want) || len(posts[i].Proofs) != 1 || posts[i].Deadline != 3 {
			t.Fatalf("message %d proves partitions %v, want %v", i, got, want)
		}
	}
	f.Lock()
	onChain := slices.Clone(f.PostedParts[3])
	f.Unlock()
	if !slices.Equal(onChain, []uint64{0, 1, 2, 3, 4, 5, 6}) {
		t.Fatalf("partitions proven on chain: %v", onChain)
	}
}

func batchCID(t *testing.T, b *Batch) cid.Cid {
	t.Helper()
	if b.Message == nil {
		t.Fatalf("batch %v has no message", b.Partitions)
	}
	c, err := cid.Parse(b.Message.CID)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Every batch's CID is recorded when it is pushed. A restarted daemon waits
// for the messages, proves again only the batch the node lost, and the
// deadline is done when all of them are on chain.
func TestBatchesSurviveRestart(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	ts := partitioned(f, 13)
	f.Lock()
	f.Hold = true
	f.Unlock()
	rec, err := d.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "pending" || len(rec.Batches) != 3 || f.NumPushed() != 3 {
		t.Fatalf("first head: %+v %v, %d pushed", rec, err, f.NumPushed())
	}
	if got := d.recorded(rec.Key); got == nil || len(got.Batches) != 3 || got.Batches[2].Message == nil {
		t.Fatalf("recorded: %+v", got)
	}

	d.Close()
	d2, err := New(d.cfg, d.ch)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	f.Land(batchCID(t, rec.Batches[0]))
	f.Drop(batchCID(t, rec.Batches[1]))
	ts = headAt(f, 3, 3000, 3011)
	rec, err = d2.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "pending" || f.NumPushed() != 4 {
		t.Fatalf("after the restart: %+v %v, %d pushed", rec, err, f.NumPushed())
	}
	if posts := pushedPoSts(t, f); !slices.Equal(partitionsOf(posts[3]), []uint64{3, 4, 5}) {
		t.Fatalf("proven again: partitions %v, want the lost batch's", partitionsOf(posts[3]))
	}
	if len(rec.Batches) != 3 || rec.Batches[0].Outcome != "submitted" || rec.Batches[1].Outcome != "pending" || rec.Batches[2].Outcome != "pending" {
		t.Fatalf("batches: %+v %+v %+v", rec.Batches[0], rec.Batches[1], rec.Batches[2])
	}
	f.Land(batchCID(t, rec.Batches[1]))
	f.Land(batchCID(t, rec.Batches[2]))
	for h := abi.ChainEpoch(3012); h < 3015; h++ {
		ts = headAt(f, 3, 3000, h)
		if rec, err = d2.HandleDeadline(ctx, &ts, false); err != nil || rec.Outcome != "submitted" || rec.Proven != 13 || f.NumPushed() != 4 {
			t.Fatalf("height %d: %+v %v, %d pushed", h, rec, err, f.NumPushed())
		}
	}
	if !rec.final() {
		t.Fatal("not final with every batch on chain")
	}
}

// A daemon that knows nothing of the deadline (a new state dir) proves only
// the partitions the chain has no submission for.
func TestOnlyUnprovenPartitions(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	ts := partitioned(f, 13)
	f.Lock()
	f.PostedParts[3] = []uint64{0, 1, 2, 4}
	f.Unlock()
	rec, err := d.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "submitted" || rec.Proven != 5 {
		t.Fatalf("%+v %v", rec, err)
	}
	posts := pushedPoSts(t, f)
	if len(posts) != 1 || !slices.Equal(partitionsOf(posts[0]), []uint64{3, 5, 6}) {
		t.Fatalf("messages: %d, partitions %v", len(posts), partitionsOf(posts[0]))
	}

	// All of it on chain: nothing is sent, also not by a manual run.
	d2 := newTestDaemon(t, f)
	for _, manual := range []bool{false, true} {
		rec, err = d2.HandleDeadline(ctx, &ts, manual)
		if err != nil || rec.Outcome != "already_proven" || f.NumPushed() != 1 {
			t.Fatalf("manual=%v: %+v %v, %d pushed", manual, rec, err, f.NumPushed())
		}
	}
}

// fm-wpost names the sectors it can't read; they are left out, the proof is
// made again, and the message names them as skipped in their partition.
func TestFaultySectorsAreSkipped(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	wpost := filepath.Join(d.cfg.Storage.BinDir, "fm-wpost")
	script := `#!/bin/sh
req=$(cat); echo run >> "$0.runs"
case "$req" in *'"sector_number":1,'*) echo '{"ok":false,"error":{"kind":"faulty_sectors","message":"unreadable","sectors":[1]}}'; exit 1;; esac
echo '{"ok":true,"proofs":[{"post_proof":10,"proof":"AAAA"}]}'
`
	if err := os.WriteFile(wpost, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	ts := partitioned(f, 4)
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err != nil || rec.Outcome != "submitted" || rec.Proven != 3 || !slices.Equal(rec.Skipped, []uint64{1}) {
		t.Fatalf("%+v %v", rec, err)
	}
	if runs, _ := os.ReadFile(wpost + ".runs"); strings.Count(string(runs), "run") != 2 {
		t.Fatalf("fm-wpost ran %q", runs)
	}
	posts := pushedPoSts(t, f)
	if len(posts) != 1 || len(posts[0].Partitions) != 2 {
		t.Fatalf("messages: %+v", posts)
	}
	for i, want := range [][]uint64{{1}, {}} {
		got, err := posts[0].Partitions[i].Skipped.All(10)
		if err != nil || !slices.Equal(got, want) && len(got)+len(want) > 0 {
			t.Fatalf("partition %d skips %v, want %v (%v)", i, got, want, err)
		}
	}
}

// With every sector unreadable nothing is sent, but the deadline is not
// written off: it is tried again on later heads, further and further apart,
// and proven once the files are back.
func TestAllFaultyIsRetried(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	wpost := filepath.Join(d.cfg.Storage.BinDir, "fm-wpost")
	script := `#!/bin/sh
cat >/dev/null; echo run >> "$0.runs"
if [ ! -e "$0.mounted" ]; then echo '{"ok":false,"error":{"kind":"faulty_sectors","message":"unreadable","sectors":[0,1]}}'; exit 1; fi
echo '{"ok":true,"proofs":[{"post_proof":10,"proof":"AAAA"}]}'
`
	if err := os.WriteFile(wpost, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	runs := func() int {
		data, _ := os.ReadFile(wpost + ".runs")
		return strings.Count(string(data), "run")
	}
	ctx := context.Background()
	ts := partitioned(f, 2)
	rec, err := d.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "all_faulty" || rec.final() || !slices.Equal(rec.Skipped, []uint64{0, 1}) || runs() != 1 {
		t.Fatalf("first head: %+v %v, %d runs", rec, err, runs())
	}
	// Tries at 3011 (one epoch later) and 3013 (two after that), not between.
	for _, step := range []struct {
		h    abi.ChainEpoch
		runs int
	}{{3011, 2}, {3012, 2}, {3013, 3}, {3014, 3}, {3016, 3}} {
		ts = headAt(f, 3, 3000, step.h)
		rec, err = d.HandleDeadline(ctx, &ts, false)
		if err != nil || rec.Outcome != "all_faulty" || runs() != step.runs {
			t.Fatalf("height %d: %+v %v, %d runs, want %d", step.h, rec, err, runs(), step.runs)
		}
	}
	if err := os.WriteFile(wpost+".mounted", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	ts = headAt(f, 3, 3000, 3017)
	rec, err = d.HandleDeadline(ctx, &ts, false)
	if err != nil || rec.Outcome != "submitted" || rec.Proven != 2 || len(rec.Skipped) != 0 || f.NumPushed() != 1 || !rec.final() {
		t.Fatalf("mounted again: %+v %v, %d pushed", rec, err, f.NumPushed())
	}
}

// flakyNode is the fake behind a proxy that can lose the answer to a push
// (lose), having passed the push on to the node or not (deliver).
func flakyNode(t *testing.T, f *testchain.Fake, lose, deliver *atomic.Bool) *lotus.Client {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte("MpoolPushMessage")) && lose.Load() {
			if deliver.Load() {
				f.ServeHTTP(httptest.NewRecorder(), r)
			}
			http.Error(w, "upstream trouble", http.StatusBadGateway)
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return lotus.NewClient(srv.URL, testchain.Token)
}

// A push whose answer is lost may have reached the node. The deadline is not
// proven again while the message is in the pool or its partitions are on
// chain; only when it is nowhere.
func TestUnknownPushOutcome(t *testing.T) {
	for _, tc := range []struct {
		name          string
		deliver, hold bool
	}{{"in the pool", true, true}, {"landed", true, false}, {"never arrived", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			f := testchain.New(t)
			d := newTestDaemon(t, f)
			var lose, deliver atomic.Bool
			lose.Store(true)
			deliver.Store(tc.deliver)
			d.ch.Node = flakyNode(t, f, &lose, &deliver)
			ctx := context.Background()
			ts := provable(f)
			f.Lock()
			f.Hold = tc.hold
			f.Unlock()
			sent := map[bool]int{true: 1, false: 0}[tc.deliver]

			rec, err := d.HandleDeadline(ctx, &ts, false)
			if err != nil || rec.Outcome != "unknown" || rec.final() || f.NumPushed() != sent {
				t.Fatalf("lost answer: %+v %v, %d pushed", rec, err, f.NumPushed())
			}
			lose.Store(false)
			// The same head again: too early to tell, unless the chain has it.
			if rec, err = d.HandleDeadline(ctx, &ts, true); err != nil || (rec.Outcome != "unknown" && tc.name != "landed") || f.NumPushed() != sent {
				t.Fatalf("same head: %+v %v, %d pushed", rec, err, f.NumPushed())
			}
			ts = headAt(f, 3, 3000, 3011)
			rec, err = d.HandleDeadline(ctx, &ts, false)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.name {
			case "in the pool":
				if rec.Outcome != "pending" || rec.Message == nil || rec.Message.CID != f.LastCID().String() || f.NumPushed() != 1 {
					t.Fatalf("%+v, %d pushed", rec, f.NumPushed())
				}
				f.Land(f.LastCID())
				ts = headAt(f, 3, 3000, 3012)
				if rec, _ = d.HandleDeadline(ctx, &ts, false); rec.Outcome != "submitted" || f.NumPushed() != 1 {
					t.Fatalf("landed: %+v, %d pushed", rec, f.NumPushed())
				}
			case "landed":
				if rec.Outcome != "already_proven" || f.NumPushed() != 1 {
					t.Fatalf("%+v, %d pushed", rec, f.NumPushed())
				}
			default:
				if rec.Outcome != "submitted" || f.NumPushed() != 1 {
					t.Fatalf("%+v, %d pushed", rec, f.NumPushed())
				}
			}
		})
	}
}

// logLines reads wpost.jsonl.
func logLines(t *testing.T, d *Daemon) []map[string]any {
	t.Helper()
	lines, err := store.ReadJSONL[map[string]any](d.path("wpost.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return lines
}

// A deadline waiting for its message is written to wpost.jsonl once, not on
// every head.
func TestPendingIsLoggedOnce(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	ts := provable(f)
	f.Lock()
	f.Hold = true
	f.Unlock()
	for h := abi.ChainEpoch(3010); h < 3016; h++ {
		ts = headAt(f, 3, 3000, h)
		if rec, err := d.HandleDeadline(ctx, &ts, false); err != nil || rec.Outcome != "pending" {
			t.Fatalf("%+v %v", rec, err)
		}
	}
	if lines := logLines(t, d); len(lines) != 1 || lines[0]["outcome"] != "pending" {
		t.Fatalf("wpost.jsonl: %v", lines)
	}
	f.Land(f.LastCID())
	ts = headAt(f, 3, 3000, 3016)
	if rec, _ := d.HandleDeadline(ctx, &ts, false); rec.Outcome != "submitted" {
		t.Fatalf("%+v", rec)
	}
	if lines := logLines(t, d); len(lines) != 2 || lines[1]["outcome"] != "submitted" {
		t.Fatalf("wpost.jsonl: %v", lines)
	}
}

// recoveryLines are the recovery declarations in wpost.jsonl.
func recoveryLines(t *testing.T, d *Daemon) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range logLines(t, d) {
		if l["kind"] == "recovery" {
			out = append(out, l)
		}
	}
	return out
}

func faultyIn(f *testchain.Fake, dl uint64, sector abi.SectorNumber) {
	f.Lock()
	defer f.Unlock()
	activeSector(f, sector)
	faulty := bitfield.NewFromSet([]uint64{uint64(sector)})
	f.Partitions[dl] = []lotus.Partition{{AllSectors: faulty, LiveSectors: faulty, ActiveSectors: bitfield.New(), FaultySectors: faulty, RecoveringSectors: bitfield.New()}}
}

// A recovery declaration is persisted and logged: a restarted daemon waits
// for the pending one instead of sending a second, and one the node lost is
// sent again.
func TestRecoveryDeclarationSurvivesRestart(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	ctx := context.Background()
	faultyIn(f, 5, 9)
	f.Lock()
	f.Hold = true
	f.Unlock()
	ts := headAt(f, 3, 3000, 3001)
	if _, err := d.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 1 {
		t.Fatalf("%v, %d pushed", err, f.NumPushed())
	}
	lines := logLines(t, d)
	if len(lines) != 1 || lines[0]["kind"] != "recovery" || lines[0]["outcome"] != "pending" || lines[0]["key"] != "2820/3/0" || lines[0]["deadline"] != float64(5) {
		t.Fatalf("wpost.jsonl: %v", lines)
	}

	d.Close()
	d2, err := New(d.cfg, d.ch)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	for h := abi.ChainEpoch(3002); h < 3005; h++ {
		ts = headAt(f, 3, 3000, h)
		if _, err := d2.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 1 {
			t.Fatalf("pending declaration, height %d: %v, %d pushed", h, err, f.NumPushed())
		}
	}
	if lines := recoveryLines(t, d2); len(lines) != 1 {
		t.Fatalf("a pending declaration logged again: %v", lines)
	}

	f.Drop(f.LastCID())
	ts = headAt(f, 3, 3000, 3005)
	if _, err := d2.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 2 {
		t.Fatalf("lost declaration: %v, %d pushed", err, f.NumPushed())
	}
	f.Land(f.LastCID())
	ts = headAt(f, 3, 3000, 3006)
	if _, err := d2.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 2 {
		t.Fatalf("landed: %v, %d pushed", err, f.NumPushed())
	}
	var outcomes []string
	for _, l := range recoveryLines(t, d2) {
		outcomes = append(outcomes, l["outcome"].(string))
	}
	if !slices.Equal(outcomes, []string{"pending", "dropped", "pending", "declared"}) {
		t.Fatalf("logged outcomes: %v", outcomes)
	}
	// Once landed it is done with for this deadline.
	ts = headAt(f, 3, 3000, 3007)
	if _, err := d2.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 2 {
		t.Fatalf("%v, %d pushed", err, f.NumPushed())
	}
	// The next deadline forgets it.
	ts = headAt(f, 4, 3060, 3061)
	if _, err := d2.HandleDeadline(ctx, &ts, false); err != nil {
		t.Fatal(err)
	}
	d2.mu.Lock()
	left := len(d2.state.Recoveries)
	d2.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d recoveries of the last deadline kept", left)
	}
}

// A declaration pushed with unknown outcome is looked for in the pool before
// it is made again.
func TestUnknownRecoveryOutcome(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	var lose, deliver atomic.Bool
	lose.Store(true)
	deliver.Store(true)
	d.ch.Node = flakyNode(t, f, &lose, &deliver)
	ctx := context.Background()
	faultyIn(f, 5, 9)
	f.Lock()
	f.Hold = true
	f.Unlock()
	ts := headAt(f, 3, 3000, 3001)
	if _, err := d.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 1 {
		t.Fatalf("%v, %d pushed", err, f.NumPushed())
	}
	lose.Store(false)
	for h := abi.ChainEpoch(3001); h < 3004; h++ {
		ts = headAt(f, 3, 3000, h)
		if _, err := d.HandleDeadline(ctx, &ts, false); err != nil || f.NumPushed() != 1 {
			t.Fatalf("height %d: %v, %d pushed", h, err, f.NumPushed())
		}
	}
	d.mu.Lock()
	rv := *d.state.Recoveries["2820/3/0"]
	d.mu.Unlock()
	if rv.Outcome != "pending" || rv.Message == nil || rv.Message.CID != f.LastCID().String() {
		t.Fatalf("%+v", rv)
	}
}

// The recovery cutoff is tested against the head after the proof, not the
// one before it: a proof that took until the cutoff leaves no declaration to
// send.
func TestNoRecoveryAfterALongProof(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	faultyIn(f, 5, 9)
	ts := provable(f)
	f.Lock()
	// The chain moves on while the proof is made and pushed.
	f.OnPush = func() { f.Height = 3000 + 2*miner.WPoStChallengeWindow - miner.FaultDeclarationCutoff - 1 }
	f.Unlock()
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err != nil || rec.Outcome != "submitted" || f.NumPushed() != 1 {
		t.Fatalf("%+v %v, %d pushed", rec, err, f.NumPushed())
	}
}

// The last declaration goes out recoveryMargin epochs before the cutoff.
func TestRecoveryCutoffMargin(t *testing.T) {
	cutoff := 3000 + 2*miner.WPoStChallengeWindow - miner.FaultDeclarationCutoff
	for h, want := range map[abi.ChainEpoch]int{cutoff - 1: 0, cutoff - recoveryMargin: 0, cutoff - recoveryMargin - 1: 1} {
		f := testchain.New(t)
		d := newTestDaemon(t, f)
		faultyIn(f, 5, 9)
		ts := headAt(f, 3, 3000, h)
		if _, err := d.HandleDeadline(context.Background(), &ts, false); err != nil || f.NumPushed() != want {
			t.Fatalf("height %d (cutoff %d): %v, %d pushed, want %d", h, cutoff, err, f.NumPushed(), want)
		}
	}
}

// A deadline first seen too close to its end is missed if it held sectors
// and empty if it didn't; nothing is sent either way.
func TestMissedOrEmptyAtTheClose(t *testing.T) {
	for _, sectors := range []bool{true, false} {
		f := testchain.New(t)
		d := newTestDaemon(t, f)
		ctx := context.Background()
		if sectors {
			provable(f)
		}
		ts := headAt(f, 3, 3000, 3060-closeMargin-1)
		if !sectors {
			// One epoch earlier a deadline with sectors is still proven.
			ts = headAt(f, 3, 3000, 3060-closeMargin)
		}
		rec, err := d.HandleDeadline(ctx, &ts, false)
		if sectors {
			if err != nil || rec.Outcome != "submitted" {
				t.Fatalf("an epoch before the margin: %+v %v", rec, err)
			}
			continue
		}
		if err != nil || rec.Outcome != "empty" || f.NumPushed() != 0 {
			t.Fatalf("no sectors: %+v %v", rec, err)
		}
	}
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	provable(f)
	ts := headAt(f, 3, 3000, 3060-closeMargin)
	rec, err := d.HandleDeadline(context.Background(), &ts, false)
	if err != nil || rec.Outcome != "missed" || f.NumPushed() != 0 || !rec.final() {
		t.Fatalf("with sectors: %+v %v, %d pushed", rec, err, f.NumPushed())
	}
}

// trigger is refused while the duty is paused, unless forced, and marks
// pause as destructive for the front ends.
func TestTriggerWhilePaused(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	s := d.Server("tok")
	ctx := context.Background()
	provable(f)
	if _, err := s.Call(ctx, "pause", []byte(`{"reason":"test"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Call(ctx, "trigger", nil); err == nil || !strings.Contains(err.Error(), "paused") || f.NumPushed() != 0 {
		t.Fatalf("trigger while paused: %v, %d pushed", err, f.NumPushed())
	}
	if _, err := s.Call(ctx, "trigger", []byte(`{"force":false}`)); err == nil || f.NumPushed() != 0 {
		t.Fatalf("force=false while paused: %v", err)
	}
	out, err := s.Call(ctx, "trigger", []byte(`{"force":true}`))
	if err != nil || out.(*Record).Outcome != "submitted" || f.NumPushed() != 1 || d.busy.Load() {
		t.Fatalf("forced: %+v %v, %d pushed", out, err, f.NumPushed())
	}
	for _, tool := range s.Tools() {
		if tool.Destructive != (tool.Name == "pause") {
			t.Fatalf("tool %s: destructive=%v", tool.Name, tool.Destructive)
		}
	}
}

// The manual run is the daemon's, not the request's: a caller that goes away
// doesn't stop it.
func TestTriggerOutlivesItsCaller(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	s := d.Server("tok")
	provable(f)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out, err := s.Call(ctx, "trigger", nil)
	if err != nil || out.(*Record).Outcome != "submitted" || f.NumPushed() != 1 {
		t.Fatalf("%+v %v, %d pushed", out, err, f.NumPushed())
	}
	// A daemon that is stopping starts none.
	dctx, stop := context.WithCancel(context.Background())
	d.base = dctx
	stop()
	if _, err := s.Call(context.Background(), "trigger", nil); err == nil {
		t.Fatal("trigger on a stopping daemon")
	}
}

// Shutdown waits for the run in flight.
func TestWaitIdle(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	if !d.waitIdle(time.Second) {
		t.Fatal("idle daemon")
	}
	if !d.acquire() {
		t.Fatal("acquire")
	}
	if d.waitIdle(100 * time.Millisecond) {
		t.Fatal("did not wait for the run")
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		d.busy.Store(false)
	}()
	start := time.Now()
	if !d.waitIdle(10*time.Second) || time.Since(start) < 150*time.Millisecond {
		t.Fatalf("waited %s", time.Since(start))
	}
}

// The daemon may send its two methods and nothing else to the miner actor.
func TestMethodAllowlist(t *testing.T) {
	f := testchain.New(t)
	d := newTestDaemon(t, f)
	for m, ok := range map[abi.MethodNum]bool{
		actors.MethodSubmitWindowedPoSt: true, actors.MethodDeclareFaultsRecovered: true,
		actors.MethodWithdrawBalance: false, actors.MethodPreCommitSectorBatch2: false,
	} {
		if err := d.ch.CheckTarget(f.Miner, m); (err == nil) != ok {
			t.Fatalf("method %d: %v", m, err)
		}
	}
}
