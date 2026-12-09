package wdpost

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/filecoin-project/go-address"
	"github.com/filecoin-project/go-bitfield"
	"github.com/filecoin-project/go-state-types/abi"
	"github.com/filecoin-project/go-state-types/builtin/v19/miner"
	"github.com/filecoin-project/go-state-types/crypto"
	"github.com/filecoin-project/go-state-types/dline"
	"github.com/filecoin-project/go-state-types/proof"
	"github.com/ipfs/go-cid"

	"github.com/dire-states/filharmony-common/actors"
	"github.com/dire-states/filharmony-common/chain"
	"github.com/dire-states/filharmony-common/lotus"
	"github.com/dire-states/filharmony-common/post"
	"github.com/dire-states/filharmony-common/runner"
	"github.com/dire-states/filharmony-common/store"
)

// submitConfidence is how many epochs into a deadline Lotus waits before
// submitting, so the challenge can't be reorged out (wdpost_changehandler.go).
const submitConfidence = 4

// closeMargin stops trying to submit this close to the deadline's end.
const closeMargin = 2

// recoveryMargin is how many epochs before the fault cutoff of the deadline
// two ahead the last recovery declaration is sent. The actor rejects one
// executed at the cutoff epoch or later (dline.Info.FaultCutoffPassed), and a
// message sent at head h is executed at h+1 at the earliest, so without a
// margin the last declarations paid gas for nothing.
const recoveryMargin = 2

// maxChainFailures is how often a message that failed on chain is sent again
// for one partition (or one recovery declaration). Each failure paid gas, and
// what failed once (a proof the chain rejects) mostly fails again.
const maxChainFailures = 2

// maxSkipRetries bounds how often a PoSt is regenerated after skipping
// faulty sectors.
const maxSkipRetries = 5

// maxRetryBackoff caps, in epochs, the pause between two tries at partitions
// whose sectors were all unreadable. It doubles from one epoch.
const maxRetryBackoff = 8

// noWait is the wait of a push that is not waited for: chain.Push takes zero
// as the configured wait, so this is the shortest one. The CID is recorded
// and the message looked for afterwards.
const noWait = time.Nanosecond

// Record is the outcome of one deadline, kept in state.json and appended to
// wpost.jsonl whenever it changes.
type Record struct {
	Key         string         `json:"key"`
	Deadline    uint64         `json:"deadline"`
	PeriodStart abi.ChainEpoch `json:"period_start"`
	Open        abi.ChainEpoch `json:"open"`
	Close       abi.ChainEpoch `json:"close"`
	// Outcome: empty (nothing to prove), already_proven, submitted,
	// pending, unknown, failed, all_faulty, missed. With several batches it
	// sums them up: pending or unknown while one of them is, failed if one
	// failed, all_faulty if no batch had a readable sector.
	Outcome string `json:"outcome"`
	// Partitions are the ones with something to prove. Proven, Skipped and
	// ProofMs are the batches' totals, Message is the last one sent.
	Partitions []uint64      `json:"partitions,omitempty"`
	Proven     uint64        `json:"sectors_proven,omitempty"`
	Skipped    []uint64      `json:"sectors_skipped,omitempty"`
	ProofMs    int64         `json:"proof_ms,omitempty"`
	Message    *chain.Result `json:"message,omitempty"`
	Error      string        `json:"error,omitempty"`
	At         time.Time     `json:"at"`
	Manual     bool          `json:"manual,omitempty"`
	// ChainFailures counts this deadline's messages that failed on chain,
	// PartitionFailures the same per partition.
	ChainFailures     int            `json:"chain_failures,omitempty"`
	PartitionFailures map[uint64]int `json:"partition_failures,omitempty"`
	// Batches are the messages of the deadline: the chain takes at most
	// miner.PoStedPartitionsMax partitions in one.
	Batches []*Batch `json:"batches,omitempty"`
	// Retries counts the tries that found a batch all_faulty; the next one
	// is not before RetryAt.
	Retries int            `json:"retries,omitempty"`
	RetryAt abi.ChainEpoch `json:"retry_at,omitempty"`
}

// Batch is one proof and its SubmitWindowedPoSt message.
type Batch struct {
	Partitions []uint64 `json:"partitions"`
	// Outcome: submitted, already_proven (on chain, but not by a message
	// followed here), pending, unknown (pushed with unknown outcome), failed
	// (the proof, or the message on chain) or all_faulty.
	Outcome string        `json:"outcome"`
	Proven  uint64        `json:"sectors_proven,omitempty"`
	Skipped []uint64      `json:"sectors_skipped,omitempty"`
	ProofMs int64         `json:"proof_ms,omitempty"`
	Message *chain.Result `json:"message,omitempty"`
	Error   string        `json:"error,omitempty"`
	// UnknownAt is the head a push with unknown outcome was made at.
	UnknownAt abi.ChainEpoch `json:"unknown_at,omitempty"`
}

// clone copies r deeply enough to be changed apart from it. Messages are
// replaced, never changed, and stay shared.
func (r *Record) clone() *Record {
	cp := *r
	cp.Partitions = slices.Clone(r.Partitions)
	cp.Skipped = slices.Clone(r.Skipped)
	if r.PartitionFailures != nil {
		cp.PartitionFailures = make(map[uint64]int, len(r.PartitionFailures))
		for k, v := range r.PartitionFailures {
			cp.PartitionFailures[k] = v
		}
	}
	cp.Batches = nil
	for _, b := range r.Batches {
		bc := *b
		bc.Partitions = slices.Clone(b.Partitions)
		bc.Skipped = slices.Clone(b.Skipped)
		cp.Batches = append(cp.Batches, &bc)
	}
	return &cp
}

// upgrade gives a record written before batches existed the one batch it
// stands for.
func (r *Record) upgrade() {
	if len(r.Batches) > 0 || r.Message == nil {
		return
	}
	r.Batches = []*Batch{{Partitions: slices.Clone(r.Partitions), Outcome: r.Outcome, Proven: r.Proven, Skipped: slices.Clone(r.Skipped), ProofMs: r.ProofMs, Message: r.Message, Error: r.Error}}
	if r.Outcome == "failed" && r.PartitionFailures == nil {
		r.PartitionFailures = map[uint64]int{}
		for _, p := range r.Partitions {
			r.PartitionFailures[p] = r.ChainFailures
		}
	}
}

// givenUp reports whether partition p failed on chain too often to be sent
// again.
func (r *Record) givenUp(p uint64) bool { return r.PartitionFailures[p] >= maxChainFailures }

// final reports whether a deadline needs no more work.
func (r *Record) final() bool {
	switch r.Outcome {
	case "empty", "already_proven", "missed":
		return true
	}
	if len(r.Batches) == 0 {
		// Nothing was provable (every sector faulty on chain), or a record
		// from before batches existed.
		switch r.Outcome {
		case "submitted", "all_faulty":
			return true
		case "failed":
			return r.ChainFailures >= maxChainFailures
		}
		return false
	}
	for _, b := range r.Batches {
		switch b.Outcome {
		case "submitted", "already_proven":
		case "failed":
			// One that failed on chain is left alone after maxChainFailures.
			if b.Message == nil || !allOf(b.Partitions, r.givenUp) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// summarize sets the deadline's totals and outcome from its batches.
func (r *Record) summarize() {
	if len(r.Batches) == 0 {
		return
	}
	slices.SortStableFunc(r.Batches, func(a, b *Batch) int { return slices.Compare(a.Partitions, b.Partitions) })
	r.Proven, r.Skipped, r.ProofMs, r.Message, r.Error = 0, nil, 0, nil, ""
	n := map[string]int{}
	for _, b := range r.Batches {
		n[b.Outcome]++
		r.Proven += b.Proven
		r.Skipped = append(r.Skipped, b.Skipped...)
		r.ProofMs += b.ProofMs
		if b.Message != nil {
			r.Message = b.Message
		}
		if r.Error == "" {
			r.Error = b.Error
		}
	}
	slices.Sort(r.Skipped)
	switch {
	case n["pending"] > 0:
		r.Outcome = "pending"
	case n["unknown"] > 0:
		r.Outcome = "unknown"
	case n["failed"] > 0:
		r.Outcome = "failed"
	case n["all_faulty"] == len(r.Batches):
		r.Outcome = "all_faulty"
	case n["already_proven"] == len(r.Batches):
		r.Outcome = "already_proven"
	default:
		r.Outcome = "submitted"
	}
}

// settle sets b's outcome from where its message is.
func (r *Record) settle(b *Batch, res *chain.Result, l *lotus.MsgLookup) {
	switch {
	case l == nil:
		b.Outcome = "pending"
		if b.Message == nil {
			b.Message = res
		}
	case res.Status == chain.StatusFailed:
		b.Outcome, b.Message = "failed", res
		b.Error = fmt.Sprintf("the message failed on chain with exit code %d", *res.ExitCode)
		r.ChainFailures++
		if r.PartitionFailures == nil {
			r.PartitionFailures = map[uint64]int{}
		}
		for _, p := range b.Partitions {
			r.PartitionFailures[p]++
		}
	default:
		b.Outcome, b.Message, b.Error = "submitted", res, ""
	}
}

func allOf(ps []uint64, f func(uint64) bool) bool {
	for _, p := range ps {
		if !f(p) {
			return false
		}
	}
	return true
}

func recordKey(di *dline.Info) string { return fmt.Sprintf("%d/%d", di.PeriodStart, di.Index) }

// sameButTime reports whether a and b differ in nothing but their time.
func sameButTime[T any](a, b T, at func(*T) *time.Time) bool {
	*at(&a), *at(&b) = time.Time{}, time.Time{}
	ja, err1 := json.Marshal(a)
	jb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ja, jb)
}

// record stores a copy of r, so the caller can go on changing its own, and
// appends it to wpost.jsonl. A record that says what the stored one says is
// left alone: a deadline waiting for its message is looked at on every head.
func (d *Daemon) record(r *Record) {
	cp := r.clone()
	d.mu.Lock()
	if old := d.state.Done[cp.Key]; old != nil && sameButTime(*old, *cp, func(r *Record) *time.Time { return &r.At }) {
		r.At = old.At
		d.mu.Unlock()
		return
	}
	cp.At = time.Now().UTC()
	r.At = cp.At
	d.state.Done[cp.Key] = cp
	// Keep two proving periods of records.
	for k, v := range d.state.Done {
		if v.PeriodStart < cp.PeriodStart-abi.ChainEpoch(miner.WPoStProvingPeriod) {
			delete(d.state.Done, k)
		}
	}
	err := d.saveLocked()
	d.mu.Unlock()
	if err != nil {
		log.Printf("wpost: saving state: %v", err)
	}
	if err := store.AppendJSONL(d.path("wpost.jsonl"), cp); err != nil {
		log.Printf("wpost: appending log: %v", err)
	}
}

// recorded returns a copy of the record for key, or nil.
func (d *Daemon) recorded(key string) *Record {
	d.mu.Lock()
	defer d.mu.Unlock()
	r := d.state.Done[key]
	if r == nil {
		return nil
	}
	return r.clone()
}

// postProof returns the miner's Window PoSt proof type, from the chain.
func (d *Daemon) postProof(ctx context.Context, maddr address.Address) (abi.RegisteredPoStProof, error) {
	d.mu.Lock()
	p := d.proof
	d.mu.Unlock()
	if p != 0 {
		return p, nil
	}
	mi, err := d.ch.Node.StateMinerInfo(ctx, maddr)
	if err != nil {
		return 0, fmt.Errorf("miner info: %w", err)
	}
	d.mu.Lock()
	d.proof = mi.WindowPoStProofType
	d.mu.Unlock()
	return mi.WindowPoStProofType, nil
}

// HandleDeadline proves and submits the deadline open at ts, if it has
// anything to prove and hasn't been handled; manual forces a new attempt.
// Then, once per deadline, it declares recoveries for the deadline two ahead,
// whatever happened to this one: faults in a deadline after an empty one are
// recovered too.
func (d *Daemon) HandleDeadline(ctx context.Context, ts *lotus.TipSet, manual bool) (*Record, error) {
	maddr, err := d.ch.Actor()
	if err != nil {
		return nil, nil // no miner yet: nothing to do
	}
	di, err := d.ch.Node.StateMinerProvingDeadline(ctx, maddr, ts.Cids)
	if err != nil {
		return nil, fmt.Errorf("proving deadline: %w", err)
	}
	d.lastDeadline.Store(&Schedule{Index: di.Index, Open: di.Open, Close: di.Close, PeriodStart: di.PeriodStart})
	if !di.PeriodStarted() {
		return nil, nil
	}
	d.closePending(ctx, di)
	rec, err := d.proveIfDue(ctx, maddr, di, ts, manual)

	key := recordKey(di)
	d.mu.Lock()
	due := d.recovered != key
	d.mu.Unlock()
	if !due {
		return rec, err
	}
	// The proof may have taken most of the deadline: what is still worth
	// declaring, and how long checking it may take, is decided by the head
	// of now, not by the one this run started with.
	now, herr := d.ch.Node.ChainHead(ctx)
	if herr != nil {
		log.Printf("wpost: recoveries: chain head: %v", herr)
		return rec, err
	}
	if now.Height < ts.Height {
		now = ts
	}
	// Recoveries for the deadline two ahead must be on chain before its
	// fault cutoff, which is that long before it opens.
	cutoff := min(di.Close-closeMargin, di.Open+2*di.WPoStChallengeWindow-di.FaultDeclarationCutoff) - recoveryMargin
	if now.Height < cutoff {
		if rerr := d.declareRecoveries(ctx, maddr, di, now, cutoff-now.Height); rerr != nil {
			log.Printf("wpost: recoveries for deadline %d: %v", (di.Index+2)%di.WPoStPeriodDeadlines, rerr)
		} else {
			d.mu.Lock()
			d.recovered = key
			d.mu.Unlock()
		}
	}
	return rec, err
}

// closePending settles the records that deadlines before the open one left
// waiting for a message: it landed after all, or the deadline was missed.
func (d *Daemon) closePending(ctx context.Context, di *dline.Info) {
	key := recordKey(di)
	var left []*Record
	d.mu.Lock()
	for k, r := range d.state.Done {
		if k != key && (r.Outcome == "pending" || r.Outcome == "unknown") {
			left = append(left, r.clone())
		}
	}
	d.mu.Unlock()
	for _, r := range left {
		r.upgrade()
		d.settleBatches(ctx, r)
		r.summarize()
		if r.Outcome == "pending" || r.Outcome == "unknown" {
			open := 0
			for _, b := range r.Batches {
				if b.Outcome == "pending" || b.Outcome == "unknown" {
					open++
				}
			}
			if open == len(r.Batches) {
				r.Outcome, r.Error = "missed", "the deadline closed with its message not on chain"
			} else {
				r.Outcome, r.Error = "failed", fmt.Sprintf("the deadline closed with %d of its %d messages not on chain", open, len(r.Batches))
			}
		}
		d.record(r)
	}
}

// settleBatches looks where the pending messages of rec are. A batch whose
// message the node lost is taken out, so its partitions are proven again.
func (d *Daemon) settleBatches(ctx context.Context, rec *Record) {
	var kept []*Batch
	for _, b := range rec.Batches {
		if b.Outcome == "pending" && b.Message != nil {
			if c, err := cid.Parse(b.Message.CID); err == nil {
				res, l := d.ch.Poll(ctx, c)
				if res.Status == chain.StatusDropped {
					log.Printf("wpost: deadline %d partitions %v: message %s is gone from the node; proving again", rec.Deadline, b.Partitions, c)
					continue
				}
				rec.settle(b, res, l)
			}
		}
		kept = append(kept, b)
	}
	rec.Batches = kept
}

// unknownOutcome reports whether err is chain.Push not knowing if the message
// reached the node.
func unknownOutcome(err error) bool {
	return errors.Is(err, chain.ErrOutcomeUnknown)
}

// findMessage looks for a message to our actor with method and params that
// match, in the node's pool and in the head tipset (whose messages have left
// the pool but are not executed yet). The sender is not compared: the pool
// has the worker's key address where the miner info has its ID, and nobody
// else's message of these methods does anything on our actor.
func (d *Daemon) findMessage(ctx context.Context, maddr address.Address, method abi.MethodNum, head lotus.TSK, match func(params []byte) bool) (cid.Cid, bool, error) {
	is := func(m lotus.Message) bool { return m.To == maddr && m.Method == method && match(m.Params) }
	pending, err := d.ch.Node.MpoolPending(ctx)
	if err != nil {
		return cid.Undef, false, fmt.Errorf("message pool: %w", err)
	}
	for _, p := range pending {
		if is(p.Message) {
			return p.CID, true, nil
		}
	}
	inHead, err := d.ch.Node.ChainGetMessagesInTipset(ctx, head)
	if err != nil {
		return cid.Undef, false, fmt.Errorf("messages of the head: %w", err)
	}
	for _, m := range inHead {
		if is(m.Message) {
			return m.Cid, true, nil
		}
	}
	return cid.Undef, false, nil
}

// resolveUnknown decides about a batch whose push had an unknown outcome and
// whose partitions are not proven on chain: it stays (true) while the message
// can't be ruled out, and becomes pending when the message is found. Only one
// that is neither in the pool nor in the head, on a head after the push, is
// proven again.
func (d *Daemon) resolveUnknown(ctx context.Context, maddr address.Address, dl uint64, b *Batch, ts *lotus.TipSet) bool {
	if ts.Height <= b.UnknownAt {
		return true
	}
	id, found, err := d.findMessage(ctx, maddr, actors.MethodSubmitWindowedPoSt, ts.Cids, func(params []byte) bool {
		var p miner.SubmitWindowedPoStParams
		if p.UnmarshalCBOR(bytes.NewReader(params)) != nil || p.Deadline != dl {
			return false
		}
		return slices.ContainsFunc(p.Partitions, func(pp miner.PoStPartition) bool { return slices.Contains(b.Partitions, pp.Index) })
	})
	switch {
	case err != nil:
		log.Printf("wpost: deadline %d partitions %v: looking for the message of unknown outcome: %v", dl, b.Partitions, err)
		return true
	case found:
		b.Outcome, b.Error = "pending", ""
		b.Message = &chain.Result{Status: chain.StatusPending, CID: id.String()}
		return true
	}
	log.Printf("wpost: deadline %d partitions %v: the push of unknown outcome left no message in the node; proving again", dl, b.Partitions)
	return false
}

func (d *Daemon) proveIfDue(ctx context.Context, maddr address.Address, di *dline.Info, ts *lotus.TipSet, manual bool) (*Record, error) {
	key := recordKey(di)
	prev := d.recorded(key)
	if prev != nil && prev.final() && !manual {
		return prev, nil
	}
	rec := &Record{Key: key, Deadline: di.Index, PeriodStart: di.PeriodStart, Open: di.Open, Close: di.Close, Manual: manual}
	if prev != nil {
		rec = prev
		rec.upgrade()
	}
	done := func() (*Record, error) {
		rec.summarize()
		d.record(rec)
		return rec, nil
	}

	// Messages of earlier heads may still be on their way: they are looked
	// for instead of proving again, whoever asks. Only one that the node has
	// lost is sent again.
	d.settleBatches(ctx, rec)

	if ts.Height < di.Open+submitConfidence {
		if prev != nil {
			return done()
		}
		return nil, nil // too early in the deadline; a later head handles it
	}
	if ts.Height >= di.Close-closeMargin {
		if prev != nil {
			return done()
		}
		parts, err := d.ch.Node.StateMinerPartitions(ctx, maddr, di.Index, ts.Cids)
		if err != nil {
			return nil, fmt.Errorf("partitions of deadline %d: %w", di.Index, err)
		}
		rec.Outcome, rec.Error = "missed", "the deadline closed before it was handled"
		if !hasLive(parts) {
			rec.Outcome, rec.Error = "empty", ""
		}
		d.record(rec)
		return rec, nil
	}

	parts, err := d.ch.Node.StateMinerPartitions(ctx, maddr, di.Index, ts.Cids)
	if err != nil {
		return nil, fmt.Errorf("partitions of deadline %d: %w", di.Index, err)
	}
	if !hasLive(parts) {
		if len(rec.Batches) == 0 {
			rec.Outcome, rec.Error = "empty", ""
		}
		return done()
	}

	// What to prove in each partition: live, minus faulty, plus those
	// declared recovering. A partition with nothing of that is left out.
	toProve := map[uint64]bitfield.BitField{}
	rec.Partitions = nil
	for i, p := range parts {
		tp, err := bitfield.SubtractBitField(p.LiveSectors, p.FaultySectors)
		if err != nil {
			return nil, err
		}
		if tp, err = bitfield.MergeBitFields(tp, p.RecoveringSectors); err != nil {
			return nil, err
		}
		if n, _ := tp.Count(); n > 0 {
			toProve[uint64(i)] = tp
			rec.Partitions = append(rec.Partitions, uint64(i))
		}
	}
	if len(rec.Partitions) == 0 && len(rec.Batches) == 0 {
		rec.Outcome, rec.Error = "all_faulty", ""
		d.record(rec)
		return rec, nil
	}

	// Partitions may be on chain already: after a restart, when a manual run
	// follows one that got through, or by a message whose push seemed to
	// fail. A second proof of them would only fail.
	posted := bitfield.New()
	dls, perr := d.ch.Node.StateMinerDeadlines(ctx, maddr, ts.Cids)
	if perr == nil && int(di.Index) < len(dls) {
		posted = dls[di.Index].PostSubmissions
	}
	isPosted := func(p uint64) bool {
		in, _ := posted.IsSet(p)
		return in
	}

	// Which batches stand, and which are done again.
	covered := map[uint64]bool{}
	var kept []*Batch
	for _, b := range rec.Batches {
		switch b.Outcome {
		case "submitted", "already_proven", "pending":
		case "unknown":
			if allOf(b.Partitions, isPosted) {
				b.Outcome, b.Error = "already_proven", ""
			} else if perr == nil && !d.resolveUnknown(ctx, maddr, di.Index, b, ts) {
				continue
			}
		case "failed":
			if allOf(b.Partitions, isPosted) {
				b.Outcome, b.Error = "already_proven", ""
			} else if manual || b.Message == nil || !allOf(b.Partitions, rec.givenUp) {
				continue
			}
		case "all_faulty":
			// The sectors may be readable again (a mount that came back):
			// tried again on later heads, further and further apart.
			if manual || ts.Height >= rec.RetryAt {
				continue
			}
		default:
			continue
		}
		kept = append(kept, b)
		for _, p := range b.Partitions {
			covered[p] = true
		}
	}
	rec.Batches = kept
	var todo, foreign []uint64
	for _, p := range rec.Partitions {
		switch {
		case covered[p]:
		case isPosted(p):
			foreign = append(foreign, p)
		case rec.givenUp(p) && !manual:
		default:
			todo = append(todo, p)
		}
	}
	if len(foreign) > 0 {
		rec.Batches = append(rec.Batches, &Batch{Partitions: foreign, Outcome: "already_proven"})
	}
	if len(todo) == 0 {
		if len(rec.Batches) == 0 {
			// Every partition failed on chain too often.
			rec.Outcome = "failed"
		}
		return done()
	}

	rec.Manual = manual
	faultyBefore := countOutcome(rec.Batches, "all_faulty")
	err = d.proveBatches(ctx, maddr, di, ts, toProve, todo, rec)
	if countOutcome(rec.Batches, "all_faulty") > faultyBefore {
		rec.Retries++
		rec.RetryAt = ts.Height + min(abi.ChainEpoch(1)<<min(rec.Retries-1, 10), maxRetryBackoff)
	}
	rec.summarize()
	d.record(rec)
	return rec, err
}

func countOutcome(bs []*Batch, outcome string) int {
	n := 0
	for _, b := range bs {
		if b.Outcome == outcome {
			n++
		}
	}
	return n
}

func hasLive(parts []lotus.Partition) bool {
	for _, p := range parts {
		if n, _ := p.LiveSectors.Count(); n > 0 {
			return true
		}
	}
	return false
}

// proving is what the batches of one deadline run share.
type proving struct {
	maddr      address.Address
	mid        uint64
	di         *dline.Info
	ts         *lotus.TipSet
	postProof  abi.RegisteredPoStProof
	rand       abi.Randomness
	commitRand abi.Randomness
	worker     address.Address
	delay      time.Duration
	toProve    map[uint64]bitfield.BitField
}

// proveBatches proves the partitions in todo and submits them, at most
// miner.PoStedPartitionsMax per message: the actor rejects a message with
// more ("too many partitions"), and Lotus batches the same way
// (wdpost_run.go, BatchPartitions). Each batch is one fm-wpost proof over its
// partitions' sectors and one message, appended to rec and recorded as soon
// as it is pushed. A batch that fails doesn't stop the others; the errors are
// returned together.
func (d *Daemon) proveBatches(ctx context.Context, maddr address.Address, di *dline.Info, ts *lotus.TipSet, toProve map[uint64]bitfield.BitField, todo []uint64, rec *Record) error {
	var groups [][]uint64
	for c := range slices.Chunk(todo, miner.PoStedPartitionsMax) {
		groups = append(groups, slices.Clone(c))
	}
	pv, err := d.prepare(ctx, maddr, di, ts)
	if err != nil {
		for _, g := range groups {
			rec.Batches = append(rec.Batches, &Batch{Partitions: g, Outcome: "failed", Error: err.Error()})
		}
		return err
	}
	pv.toProve = toProve
	// A proof is no use once the deadline has closed, and one that hangs
	// must not keep the deadlines after it from being handled. Epochs never
	// come faster than the block delay for long, so this is the latest the
	// deadline can close. All batches share the time.
	pctx, cancel := context.WithTimeout(ctx, time.Duration(di.Close-ts.Height)*pv.delay)
	defer cancel()

	var errs []error
	for i, g := range groups {
		b := &Batch{Partitions: g}
		rec.Batches = append(rec.Batches, b)
		// Only the last message is waited for, and shortly: while the wait
		// lasts no other deadline is handled, and ours can follow each other
		// directly. The others are looked for when it is over, and what is
		// still pending then is picked up again on the next heads.
		if err := d.proveBatch(ctx, pctx, pv, rec, b, i == len(groups)-1); err != nil {
			b.Outcome, b.Error = "failed", err.Error()
			errs = append(errs, fmt.Errorf("partitions %v: %w", g, err))
		}
		rec.summarize()
		d.record(rec)
	}
	d.settleBatches(ctx, rec)
	return errors.Join(errs...)
}

func (d *Daemon) prepare(ctx context.Context, maddr address.Address, di *dline.Info, ts *lotus.TipSet) (*proving, error) {
	pv := &proving{maddr: maddr, di: di, ts: ts}
	var err error
	if pv.mid, err = address.IDFromAddress(maddr); err != nil {
		return nil, err
	}
	if pv.postProof, err = d.postProof(ctx, maddr); err != nil {
		return nil, err
	}
	ent, err := actors.AddrEntropy(maddr)
	if err != nil {
		return nil, err
	}
	if pv.rand, err = d.ch.Node.StateGetRandomnessFromBeacon(ctx, crypto.DomainSeparationTag_WindowedPoStChallengeSeed, di.Challenge, ent, ts.Cids); err != nil {
		return nil, fmt.Errorf("challenge randomness: %w", err)
	}
	if pv.commitRand, err = d.ch.Node.StateGetRandomnessFromTickets(ctx, crypto.DomainSeparationTag_PoStChainCommit, di.Challenge, nil, ts.Cids); err != nil {
		return nil, fmt.Errorf("chain commit randomness: %w", err)
	}
	if pv.worker, err = d.ch.Worker(ctx); err != nil {
		return nil, err
	}
	np, err := d.ch.NetworkParams(ctx)
	if err != nil {
		return nil, fmt.Errorf("network params: %w", err)
	}
	pv.delay = time.Duration(np.BlockDelaySecs) * time.Second
	return pv, nil
}

// proveBatch generates one proof for the partitions of b and pushes it. pctx
// bounds the proof. An error means the batch failed before anything was
// sent; every other outcome is in b.
func (d *Daemon) proveBatch(ctx, pctx context.Context, pv *proving, rec *Record, b *Batch, last bool) error {
	di := pv.di
	// Which of the batch's partitions each sector is in.
	partOf := map[uint64]int{}
	var all []post.SectorReq
	var postParts []miner.PoStPartition
	for i, pi := range b.Partitions {
		tp := pv.toProve[pi]
		infos, err := d.ch.Node.StateMinerSectors(ctx, pv.maddr, &tp, pv.ts.Cids)
		if err != nil {
			return fmt.Errorf("sector infos of partition %d: %w", pi, err)
		}
		for _, si := range infos {
			req, err := d.sectors.Req(si.SectorNumber, si.SealedCID, si.SectorKeyCID != nil)
			if err != nil {
				return err
			}
			all = append(all, req)
			partOf[uint64(si.SectorNumber)] = i
		}
		postParts = append(postParts, miner.PoStPartition{Index: pi, Skipped: bitfield.New()})
	}
	if len(all) == 0 {
		b.Outcome = "all_faulty"
		return nil
	}

	var proofs []proof.PoStProof
	skipped := map[uint64]bool{}
	for attempt := 0; ; attempt++ {
		var sectors []post.SectorReq
		for _, sr := range all {
			if !skipped[sr.SectorNumber] {
				sectors = append(sectors, sr)
			}
		}
		if len(sectors) == 0 {
			b.Outcome = "all_faulty"
			break
		}
		j, err := d.jobs.Run(pctx, "fm-wpost", nil, map[string]any{
			"post_proof": pv.postProof, "miner_id": pv.mid, "randomness": hex.EncodeToString(pv.rand), "sectors": sectors,
		}, runner.PrioPoSt)
		if err != nil {
			return err
		}
		b.ProofMs += j.DurationMs
		if j.State == runner.Done {
			if proofs, err = post.DecodeProofs(j.Result); err != nil {
				return err
			}
			b.Proven = uint64(len(sectors))
			break
		}
		if j.Error == nil || j.Error.Kind != "faulty_sectors" || attempt >= maxSkipRetries {
			return fmt.Errorf("generating Window PoSt (job %s): %v", j.ID, j.Error)
		}
		more := false
		for _, n := range j.Error.Sectors {
			if _, ours := partOf[n]; ours && !skipped[n] {
				skipped[n], more = true, true
			}
		}
		if !more {
			return fmt.Errorf("generating Window PoSt (job %s): it reported no faulty sector it was asked to prove: %v", j.ID, j.Error)
		}
	}
	for n := range skipped {
		b.Skipped = append(b.Skipped, n)
		postParts[partOf[n]].Skipped.Set(n)
	}
	slices.Sort(b.Skipped)
	if b.Outcome == "all_faulty" {
		return nil
	}

	params, err := actors.WindowPoStParams(di.Index, postParts, proofs, di.Challenge, pv.commitRand)
	if err != nil {
		return err
	}
	// Not CheckNode: after a pause the chain catches up with old heads.
	now, err := d.ch.CheckNodeForPoSt(ctx)
	if err != nil {
		return err
	}
	if now.Height >= di.Close {
		return fmt.Errorf("deadline %d closed at %d while its proof was generated", di.Index, di.Close)
	}
	wait := noWait
	if last {
		// Never past the deadline's end.
		wait = min(2*pv.delay, time.Duration(di.Close-now.Height)*pv.delay)
	}
	res, l, err := d.ch.Push(ctx, chain.PushReq{
		From: pv.worker, To: pv.maddr, Method: actors.MethodSubmitWindowedPoSt, Params: params,
		MaxFee: d.cfg.maxFee, Wait: wait,
		Record: func(c cid.Cid) error {
			// Persist the pending CID so a restart waits instead of resubmitting.
			b.Outcome, b.Message = "pending", &chain.Result{Status: chain.StatusPending, CID: c.String()}
			rec.summarize()
			d.record(rec)
			return nil
		},
	})
	if unknownOutcome(err) {
		// The message may be in the pool. Later heads look for it there and
		// on chain before this batch is proven again.
		log.Printf("wpost: deadline %d partitions %v: %v", di.Index, b.Partitions, err)
		b.Outcome, b.Error, b.UnknownAt = "unknown", err.Error(), now.Height
		return nil
	}
	if err != nil {
		return err
	}
	// A message that hasn't landed keeps the entry recorded at the push.
	rec.settle(b, res, l)
	return nil
}

// Recovery is one recovery declaration: of the faulty sectors of one
// partition of the deadline two ahead of the open one. It is kept in
// state.json while that deadline is open, so a restart doesn't declare twice,
// and appended to wpost.jsonl whenever it changes.
type Recovery struct {
	Kind string `json:"kind"` // "recovery": tells its lines in wpost.jsonl from a deadline's
	// Key is the open deadline's key and the partition: "<period start>/<index>/<partition>".
	Key       string   `json:"key"`
	Deadline  uint64   `json:"deadline"` // the deadline the sectors are in
	Partition uint64   `json:"partition"`
	Sectors   []uint64 `json:"sectors,omitempty"` // the sectors declared recovered
	// Outcome: declared (on chain), pending, unknown (pushed with unknown
	// outcome), dropped (the node lost the message), failed (on chain).
	Outcome   string         `json:"outcome"`
	Message   *chain.Result  `json:"message,omitempty"`
	Failures  int            `json:"chain_failures,omitempty"`
	Error     string         `json:"error,omitempty"`
	UnknownAt abi.ChainEpoch `json:"unknown_at,omitempty"`
	At        time.Time      `json:"at"`
}

// recordRecovery stores a copy of rv and appends it to wpost.jsonl, unless
// it says what the stored one says.
func (d *Daemon) recordRecovery(rv *Recovery) {
	cp := *rv
	cp.Sectors = slices.Clone(rv.Sectors)
	d.mu.Lock()
	if old := d.state.Recoveries[cp.Key]; old != nil && sameButTime(*old, cp, func(r *Recovery) *time.Time { return &r.At }) {
		d.mu.Unlock()
		return
	}
	cp.At = time.Now().UTC()
	rv.At = cp.At
	d.state.Recoveries[cp.Key] = &cp
	err := d.saveLocked()
	d.mu.Unlock()
	if err != nil {
		log.Printf("wpost: saving state: %v", err)
	}
	if err := store.AppendJSONL(d.path("wpost.jsonl"), &cp); err != nil {
		log.Printf("wpost: appending log: %v", err)
	}
}

// declareRecoveries checks the faulty sectors of the deadline two ahead of di
// and declares the provable ones recovered, so they are proven again there.
// A partition whose check fails doesn't stop the others. left is how many
// epochs remain for it: the checks of all partitions together get that long,
// so they end before a declaration is too late, and with it before the open
// deadline does.
func (d *Daemon) declareRecoveries(ctx context.Context, maddr address.Address, di *dline.Info, ts *lotus.TipSet, left abi.ChainEpoch) error {
	idx := (di.Index + 2) % di.WPoStPeriodDeadlines
	parts, err := d.ch.Node.StateMinerPartitions(ctx, maddr, idx, ts.Cids)
	if err != nil {
		return err
	}
	mid, err := address.IDFromAddress(maddr)
	if err != nil {
		return err
	}
	// Declarations of earlier deadlines are done with.
	prefix := recordKey(di) + "/"
	d.mu.Lock()
	pruned := false
	for k := range d.state.Recoveries {
		if !strings.HasPrefix(k, prefix) {
			delete(d.state.Recoveries, k)
			pruned = true
		}
	}
	if pruned {
		err = d.saveLocked()
	}
	d.mu.Unlock()
	if err != nil {
		log.Printf("wpost: saving state: %v", err)
	}
	np, err := d.ch.NetworkParams(ctx)
	if err != nil {
		return err
	}
	delay := time.Duration(np.BlockDelaySecs) * time.Second
	cctx, cancel := context.WithTimeout(ctx, time.Duration(left)*delay)
	defer cancel()
	var errs []error
	for pi, p := range parts {
		if err := d.recoverPartition(ctx, cctx, maddr, mid, idx, uint64(pi), p, ts, prefix+fmt.Sprint(pi), delay); err != nil {
			errs = append(errs, fmt.Errorf("partition %d: %w", pi, err))
		}
	}
	return errors.Join(errs...)
}

// recoverPartition declares the provable faulty sectors of one partition
// recovered. It returns nil once there is nothing more to do for it, and an
// error while a declaration is pending or after one failed, so that it is
// looked at again on the next head. rk names the partition in the state's
// recoveries; cctx bounds the check.
func (d *Daemon) recoverPartition(ctx, cctx context.Context, maddr address.Address, mid uint64, idx, pi uint64, p lotus.Partition, ts *lotus.TipSet, rk string, delay time.Duration) error {
	d.mu.Lock()
	rv := &Recovery{Kind: "recovery", Key: rk, Deadline: idx, Partition: pi}
	if old := d.state.Recoveries[rk]; old != nil {
		*rv = *old
		rv.Sectors = slices.Clone(old.Sectors)
	}
	d.mu.Unlock()
	// failed notes a declaration that failed on chain. Past the limit the
	// partition is left alone for this deadline.
	failed := func(res *chain.Result) error {
		rv.Outcome, rv.Message = "failed", res
		rv.Failures++
		rv.Error = fmt.Sprintf("the declaration failed on chain with exit code %d", *res.ExitCode)
		d.recordRecovery(rv)
		if rv.Failures >= maxChainFailures {
			log.Printf("wpost: deadline %d partition %d: recovery declarations failed on chain %d times; leaving it for the next proving period", idx, pi, rv.Failures)
		}
		return fmt.Errorf("declaration %s failed on chain with exit code %d (%d of %d tries)", res.CID, *res.ExitCode, rv.Failures, maxChainFailures)
	}
	if rv.Outcome == "pending" && rv.Message != nil {
		c, err := cid.Parse(rv.Message.CID)
		if err != nil {
			return err
		}
		res, l := d.ch.Poll(ctx, c)
		switch {
		case l != nil && res.Status == chain.StatusIncluded:
			rv.Outcome, rv.Message, rv.Error = "declared", res, ""
			d.recordRecovery(rv)
			return nil
		case l != nil:
			if err := failed(res); rv.Failures < maxChainFailures {
				return err
			}
		case res.Status == chain.StatusDropped:
			rv.Outcome, rv.Message = "dropped", res
			d.recordRecovery(rv)
		default:
			return fmt.Errorf("declaration %s is pending", c)
		}
	}
	toCheck, err := bitfield.SubtractBitField(p.FaultySectors, p.RecoveringSectors)
	if err != nil {
		return err
	}
	n, _ := toCheck.Count()
	if rv.Outcome == "unknown" {
		// A push whose outcome is unknown: the message may have landed (the
		// sectors are recovering then), or be on its way. Only when it is
		// nowhere, on a head after the push, is the declaration made again.
		if n == 0 {
			rv.Outcome, rv.Error = "declared", ""
			d.recordRecovery(rv)
			return nil
		}
		if ts.Height <= rv.UnknownAt {
			return errors.New("a declaration was pushed with unknown outcome; looking for it on the next head")
		}
		id, found, err := d.findMessage(ctx, maddr, actors.MethodDeclareFaultsRecovered, ts.Cids, func(params []byte) bool {
			var dp miner.DeclareFaultsRecoveredParams
			if dp.UnmarshalCBOR(bytes.NewReader(params)) != nil {
				return false
			}
			return slices.ContainsFunc(dp.Recoveries, func(r miner.RecoveryDeclaration) bool { return r.Deadline == idx && r.Partition == pi })
		})
		if err != nil {
			return err
		}
		if found {
			rv.Outcome, rv.Error = "pending", ""
			rv.Message = &chain.Result{Status: chain.StatusPending, CID: id.String()}
			d.recordRecovery(rv)
			return fmt.Errorf("declaration %s is pending", id)
		}
		log.Printf("wpost: deadline %d partition %d: the push of unknown outcome left no message in the node; declaring again", idx, pi)
	}
	if n == 0 || rv.Failures >= maxChainFailures {
		return nil
	}
	postProof, err := d.postProof(ctx, maddr)
	if err != nil {
		return err
	}
	infos, err := d.ch.Node.StateMinerSectors(ctx, maddr, &toCheck, ts.Cids)
	if err != nil {
		return err
	}
	var reqs []post.SectorReq
	for _, si := range infos {
		r, err := d.sectors.Req(si.SectorNumber, si.SealedCID, si.SectorKeyCID != nil)
		if err != nil {
			return err
		}
		reqs = append(reqs, r)
	}
	j, err := d.jobs.Run(cctx, "fm-check", nil, map[string]any{"post_proof": postProof, "miner_id": mid, "sectors": reqs}, runner.PrioPoSt)
	if err != nil {
		return err
	}
	if j.State != runner.Done {
		return fmt.Errorf("checking faulty sectors (job %s): %v", j.ID, j.Error)
	}
	var cr struct {
		Sectors []struct {
			SectorNumber uint64 `json:"sector_number"`
			OK           bool   `json:"ok"`
		} `json:"sectors"`
	}
	if err := json.Unmarshal(j.Result, &cr); err != nil {
		return err
	}
	good := bitfield.New()
	rv.Sectors = nil
	for _, c := range cr.Sectors {
		if c.OK {
			good.Set(c.SectorNumber)
			rv.Sectors = append(rv.Sectors, c.SectorNumber)
		}
	}
	if len(rv.Sectors) == 0 {
		return nil
	}
	params, err := actors.DeclareRecoveredParams(idx, pi, good)
	if err != nil {
		return err
	}
	worker, err := d.ch.Worker(ctx)
	if err != nil {
		return err
	}
	if _, err := d.ch.CheckNodeForPoSt(ctx); err != nil {
		return err
	}
	res, l, err := d.ch.Push(ctx, chain.PushReq{From: worker, To: maddr, Method: actors.MethodDeclareFaultsRecovered, Params: params, MaxFee: d.cfg.maxFee,
		Wait: 2 * delay,
		Record: func(c cid.Cid) error {
			// Persist the pending CID so a restart waits instead of declaring again.
			rv.Outcome, rv.Error = "pending", ""
			rv.Message = &chain.Result{Status: chain.StatusPending, CID: c.String()}
			d.recordRecovery(rv)
			return nil
		}})
	if err != nil {
		if unknownOutcome(err) {
			rv.Outcome, rv.Error, rv.UnknownAt = "unknown", err.Error(), ts.Height
			d.recordRecovery(rv)
		}
		return err
	}
	log.Printf("wpost: declared %d of %d faulty sectors recovered in deadline %d partition %d: %s %s", len(rv.Sectors), len(cr.Sectors), idx, pi, res.Status, res.CID)
	switch {
	case l == nil:
		return fmt.Errorf("declaration %s is pending", res.CID)
	case res.Status != chain.StatusIncluded:
		return failed(res)
	}
	rv.Outcome, rv.Message = "declared", res
	d.recordRecovery(rv)
	return nil
}
