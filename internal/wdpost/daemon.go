// Package wdpost is the Window PoSt daemon: it watches the chain head and
// proves every deadline of the miner that holds sectors, and declares faulty
// sectors recovered once they are provable again.
package wdpost

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/filecoin-project/go-address"
	"github.com/filecoin-project/go-state-types/abi"

	"github.com/dire-states/filharmony-common/actors"
	"github.com/dire-states/filharmony-common/chain"
	"github.com/dire-states/filharmony-common/config"
	"github.com/dire-states/filharmony-common/control"
	"github.com/dire-states/filharmony-common/lotus"
	"github.com/dire-states/filharmony-common/post"
	"github.com/dire-states/filharmony-common/runner"
	"github.com/dire-states/filharmony-common/store"
)

// Version is reported in /v1/status.
const Version = "0.1.0-experimental"

// Experimental is logged once at start-up.
const Experimental = "experimental software: built for a private test network, not audited; do not use on mainnet"

// state is state.json.
type state struct {
	WPoSt post.Switch `json:"wpost"`
	// Done holds the deadlines handled, keyed "<period start>/<index>", for
	// the current and previous proving period.
	Done map[string]*Record `json:"done,omitempty"`
	// Recoveries are the open deadline's recovery declarations, by
	// "<deadline key>/<partition>".
	Recoveries map[string]*Recovery `json:"recoveries,omitempty"`
}

// Daemon proves the miner's deadlines.
type Daemon struct {
	cfg     *Config
	ch      *chain.Chain
	jobs    *runner.Runner
	sectors post.Sectors
	dir     string
	lock    *os.File

	mu      sync.Mutex
	state   state
	running bool // the head watcher is up
	head    *lotus.TipSet
	headAt  time.Time
	proof   abi.RegisteredPoStProof // the miner's Window PoSt type, from the chain
	// recovered is the deadline key recoveries were last checked for.
	recovered string
	// base is the daemon's context: a manual run outlives the request that
	// asked for it, but not the daemon.
	base context.Context

	busy         atomic.Bool
	busySince    atomic.Int64 // unix seconds, while busy
	lastDeadline atomic.Pointer[Schedule]
}

// Schedule is the deadline open at the last head.
type Schedule struct {
	Index       uint64         `json:"index"`
	Open        abi.ChainEpoch `json:"open"`
	Close       abi.ChainEpoch `json:"close"`
	PeriodStart abi.ChainEpoch `json:"period_start"`
}

// New opens the state dir (taking its lock) and loads the state.
func New(cfg *Config, ch *chain.Chain) (*Daemon, error) {
	if err := os.MkdirAll(cfg.StateDir, 0o755); err != nil {
		return nil, err
	}
	lock, err := store.Lock(filepath.Join(cfg.StateDir, "wdpost.lock"))
	if err != nil {
		return nil, err
	}
	jobs, err := runner.New(cfg.Storage.BinDir, cfg.Storage.ParamsDir, cfg.Storage.ParentsDir, filepath.Join(cfg.StateDir, "jobs"))
	if err != nil {
		lock.Close()
		return nil, err
	}
	jobs.SetEnv(cfg.Tasks.Env)
	d := &Daemon{cfg: cfg, ch: ch, jobs: jobs, sectors: post.Sectors{Dirs: cfg.Storage.SectorsDirs}, dir: cfg.StateDir, lock: lock, base: context.Background()}
	err = store.ReadJSON(d.path("state.json"), &d.state)
	switch {
	case errors.Is(err, os.ErrNotExist):
		d.state.WPoSt.Enabled = *cfg.EnabledAtStart
	case err != nil:
		lock.Close()
		return nil, err
	}
	if d.state.Done == nil {
		d.state.Done = map[string]*Record{}
	}
	if d.state.Recoveries == nil {
		d.state.Recoveries = map[string]*Recovery{}
	}
	if _, err := d.jobs.MarkInterrupted(); err != nil {
		lock.Close()
		return nil, err
	}
	return d, d.saveLocked()
}

// Close releases the state dir.
func (d *Daemon) Close() { d.lock.Close() }

func (d *Daemon) path(name string) string { return filepath.Join(d.dir, name) }

func (d *Daemon) saveLocked() error { return store.WriteJSON(d.path("state.json"), &d.state) }

func (d *Daemon) enabled() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state.WPoSt.Enabled
}

// SetEnabled pauses or resumes the duty.
func (d *Daemon) SetEnabled(on bool, reason string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state.WPoSt.Set(on, reason)
	return d.saveLocked()
}

// Run watches the head and handles every new one until ctx ends.
func (d *Daemon) Run(ctx context.Context) {
	d.mu.Lock()
	d.running = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.running = false
		d.mu.Unlock()
	}()
	post.Watch(ctx, d.ch.Node, func(ts *lotus.TipSet) {
		d.mu.Lock()
		d.head, d.headAt = ts, time.Now()
		d.mu.Unlock()
		d.trigger(ctx, ts)
	}, nil)
}

// trigger handles the deadline open at ts in the background, unless a run is
// already in flight.
func (d *Daemon) trigger(ctx context.Context, ts *lotus.TipSet) {
	if !d.enabled() || ctx.Err() != nil {
		return
	}
	if !d.acquire() {
		return
	}
	go func() {
		defer d.busy.Store(false)
		if _, err := d.HandleDeadline(ctx, ts, false); err != nil && ctx.Err() == nil {
			log.Printf("wpost: %v", err)
		}
	}()
}

// acquire takes the run slot: one deadline run at a time, automatic or
// manual, so no two of them prove and submit the same deadline.
func (d *Daemon) acquire() bool {
	if !d.busy.CompareAndSwap(false, true) {
		return false
	}
	d.busySince.Store(time.Now().Unix())
	return true
}

// shutdownWait is how long a stopping daemon waits for the run in flight. A
// push that has begun is finished and its CID recorded whatever happens to
// the context, and that must not be cut off by the process ending. It stays
// under the unit's TimeoutStopSec.
const shutdownWait = 100 * time.Second

// waitIdle waits until no run is in flight, at most limit.
func (d *Daemon) waitIdle(limit time.Duration) bool {
	end := time.Now().Add(limit)
	for d.busy.Load() {
		if time.Now().After(end) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
	return true
}

// busyTooLong is one deadline at the usual block time. A run still going
// after that kept every head since from being handled.
const busyTooLong = 30 * time.Minute

// Status is the status tool's result and /v1/status detail.
type Status struct {
	Actor        string         `json:"actor,omitempty"`
	Enabled      bool           `json:"enabled"`
	Switch       post.Switch    `json:"switch"`
	Running      bool           `json:"watcher_running"`
	Busy         bool           `json:"busy"`
	HeadHeight   abi.ChainEpoch `json:"head_height,omitempty"`
	HeadSeenAgo  string         `json:"head_seen_ago,omitempty"`
	Deadline     *Schedule      `json:"current_deadline,omitempty"`
	SectorsDirs  []string       `json:"sectors_dirs"`
	TaskEnv      []string       `json:"task_env,omitempty"` // names of the [tasks] env variables, not their values
	RecentRecord []*Record      `json:"recent"`
}

// Status reports the duty's state.
func (d *Daemon) Status() *Status {
	d.mu.Lock()
	defer d.mu.Unlock()
	st := &Status{Enabled: d.state.WPoSt.Enabled, Switch: d.state.WPoSt, Running: d.running, Busy: d.busy.Load(), Deadline: d.lastDeadline.Load(), SectorsDirs: d.cfg.Storage.SectorsDirs, TaskEnv: d.cfg.Tasks.EnvKeys()}
	if a, err := d.ch.Actor(); err == nil {
		st.Actor = a.String()
	}
	if d.head != nil {
		st.HeadHeight = d.head.Height
		st.HeadSeenAgo = time.Since(d.headAt).Round(time.Second).String()
	}
	st.RecentRecord = d.recentLocked(5)
	return st
}

func (d *Daemon) recentLocked(n int) []*Record {
	var out []*Record
	for _, r := range d.state.Done {
		out = append(out, r.clone())
	}
	slices.SortFunc(out, func(a, b *Record) int { return int(b.Open - a.Open) })
	return out[:min(n, len(out))]
}

// Recent returns the n most recent deadline records.
func (d *Daemon) Recent(n int) []*Record {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.recentLocked(n)
}

// health is the /v1/status problem list.
func (d *Daemon) health(ctx context.Context) ([]string, any) {
	st := d.Status()
	var problems []string
	if st.Actor == "" {
		problems = append(problems, "no miner actor configured ([miner] actor)")
	}
	if !st.Running {
		problems = append(problems, "the head watcher is not running")
	}
	switch {
	case st.Enabled:
	case st.Switch.ChangedAt == nil:
		problems = append(problems, "Window PoSt is off: it starts disabled (enabled_at_start = false); turn it on with resume")
	case st.Switch.PausedReason == "":
		problems = append(problems, "Window PoSt is paused (no reason given)")
	default:
		problems = append(problems, "Window PoSt is paused: "+st.Switch.PausedReason)
	}
	if since := time.Since(time.Unix(d.busySince.Load(), 0)); st.Busy && since > busyTooLong {
		problems = append(problems, fmt.Sprintf("a deadline run has been going for %s; no deadline is handled until it ends", since.Round(time.Second)))
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := d.ch.CheckNodeForPoSt(cctx); err != nil {
		problems = append(problems, "node: "+err.Error())
	}
	for _, dir := range d.cfg.Storage.SectorsDirs {
		if _, err := os.Stat(dir); err != nil {
			problems = append(problems, fmt.Sprintf("sectors dir %s: %v", dir, err))
		}
	}
	if _, err := os.Stat(filepath.Join(d.cfg.Storage.BinDir, "fm-wpost")); err != nil {
		problems = append(problems, "fm-wpost missing in "+d.cfg.Storage.BinDir)
	}
	return problems, st
}

type pauseInput struct {
	Reason string `json:"reason,omitempty" jsonschema:"why it is paused (kept in status)"`
}

type triggerInput struct {
	Force bool `json:"force,omitempty" jsonschema:"run although Window PoSt is paused"`
}

type recentInput struct {
	Limit int `json:"limit,omitempty" jsonschema:"how many deadlines (default 10)"`
}

const pendingNote = "The result has the deadline's outcome and its batches, each with its message CID and a status: included, failed (on chain with a non-zero exit code; gas was paid) or pending (not seen on chain yet; later heads look for it, and prove again only if the node lost it). "

// Server returns the control server with the daemon's tools.
func (d *Daemon) Server(token string) *control.Server {
	s := control.NewServer("wdpost", d.cfg.Name, Version, token)
	s.Health = d.health
	control.Add(s, "status", "Window PoSt status",
		"Whether the duty is enabled and the head watcher runs, the current deadline, and the most recent deadline outcomes.",
		control.Read, func(context.Context, control.NoInput) (any, error) { return d.Status(), nil })
	control.Add(s, "recent", "Recent deadlines",
		"The most recent deadlines handled, newest first: outcome (empty, already_proven, submitted, pending, unknown, failed, all_faulty, missed), sectors proven and skipped, proof time, and the batches (at most 3 partitions each) with their messages.",
		control.Read, func(_ context.Context, in recentInput) (any, error) {
			if in.Limit <= 0 {
				in.Limit = 10
			}
			return d.Recent(in.Limit), nil
		})
	control.Add(s, "pause", "Pause Window PoSt",
		"Stop proving deadlines. Every deadline with sectors then faults (losing power and paying penalties), and sealers refuse to prove-commit new sectors.",
		control.Local, func(_ context.Context, in pauseInput) (any, error) {
			return d.Status(), d.SetEnabled(false, in.Reason)
		})
	s.MarkDestructive("pause")
	control.Add(s, "resume", "Resume Window PoSt", "Resume proving deadlines.",
		control.Local, func(context.Context, control.NoInput) (any, error) {
			return d.Status(), d.SetEnabled(true, "")
		})
	control.Add(s, "trigger", "Prove current deadline now",
		"Run Window PoSt for the currently open deadline now, even if this daemon counts it as handled (e.g. to retry a failure). Only does anything once the deadline is 4 epochs old and has sectors; a deadline already proven on chain, or one whose message is still pending, is not proven again. Refused while a run is in flight, and while Window PoSt is paused unless force is true. The run goes on when the caller goes away. "+pendingNote,
		control.Spends, func(_ context.Context, in triggerInput) (any, error) {
			if !d.enabled() && !in.Force {
				return nil, errors.New("Window PoSt is paused; resume it, or pass force to prove this deadline anyway")
			}
			// On the daemon's context: a client that disconnects must not
			// stop a proof half way.
			ctx := d.base
			if ctx.Err() != nil {
				return nil, errors.New("the daemon is shutting down")
			}
			if !d.acquire() {
				return nil, errors.New("a deadline run is in flight (busy in status); try again when it has ended")
			}
			defer d.busy.Store(false)
			ts, err := d.ch.Node.ChainHead(ctx)
			if err != nil {
				return nil, err
			}
			rec, err := d.HandleDeadline(ctx, ts, true)
			if rec == nil && err == nil {
				return map[string]any{"note": "nothing to do yet: no miner, the period hasn't started, or the deadline is under 4 epochs old"}, nil
			}
			return rec, err
		})
	return s
}

// Methods are the miner actor methods this daemon sends.
var Methods = []abi.MethodNum{actors.MethodSubmitWindowedPoSt, actors.MethodDeclareFaultsRecovered}

// Run starts the daemon from cfg and serves until ctx ends.
func Run(ctx context.Context, cfg *Config) error {
	log.Print(Experimental)
	ch, err := chain.New(cfg.Node, cfg.Wait, cfg.actor)
	if err != nil {
		return err
	}
	ch.Methods = Methods
	token, err := config.ReadToken(cfg.Control.TokenFile)
	if err != nil {
		return fmt.Errorf("control token: %w", err)
	}
	d, err := New(cfg, ch)
	if err != nil {
		return err
	}
	defer d.Close()
	l, err := control.Listen(cfg.Control.Listen)
	if err != nil {
		return err
	}
	if cfg.actor == address.Undef {
		log.Printf("no miner actor configured; idle until [miner] actor is set")
	} else {
		log.Printf("miner %s, sectors in %v, enabled=%v", cfg.actor, cfg.Storage.SectorsDirs, d.enabled())
	}
	d.base = ctx
	go d.Run(ctx)
	err = d.Server(token).Serve(ctx, l)
	// The state dir lock is released when this returns: not before the run
	// in flight has recorded what it sent.
	if !d.waitIdle(shutdownWait) {
		log.Printf("stopping with a deadline run still in flight after %s", shutdownWait)
	}
	return err
}
