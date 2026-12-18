// Package runtime composes telemetry, floor control and accounting into the
// participant runtime shared by the one-shot `agent` mode and, later, by agent
// runs (PROJECT.md §2.1, §7.4).
//
// It owns no protocol logic of its own: claims go through internal/arbiter
// (Arbiter + Heartbeater), frames through internal/telemetry (Writer) and the
// A5 tracks through internal/accounting. The runtime decides who acts when,
// and measures.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"anti-interrupt/internal/accounting"
	"anti-interrupt/internal/arbiter"
	"anti-interrupt/internal/config"
	"anti-interrupt/internal/domain"
	"anti-interrupt/internal/errkind"
	"anti-interrupt/internal/metrics"
	"anti-interrupt/internal/telemetry"
)

// Deps are the storage back ends. In production they are the Cassandra
// stores; tests use memstore, which implements all four.
type Deps struct {
	Telemetry  telemetry.Store
	Floor      arbiter.Store
	Heartbeats arbiter.HeartbeatStore
	Accounting accounting.Store
}

// Protocol constants not (yet) exposed as flags; all are recorded in the
// summary's parameters.
const (
	heartbeatEvery  = arbiter.DefaultHeartbeatInterval
	heartbeatTTL    = arbiter.DefaultHeartbeatTTL
	staleAfter      = 2 * time.Second
	counterWindow   = time.Second
	floorOpTimeout  = time.Second
	telemetryWrite  = 2 * time.Second
	drainTimeout    = 10 * time.Second
	writerWorkers   = 8
	skewDefault     = 60 * time.Second
	minSpeak        = 300 * time.Millisecond
	maxSpeak        = 1500 * time.Millisecond
	raceOnsetSpread = 13 * time.Millisecond // onsets fall 2–15 ms after the beat
)

// floorStats aggregates the outcomes of every participant's attempts.
type floorStats struct {
	Attempts       metrics.Counter
	Wins           metrics.Counter
	Losses         metrics.Counter
	Busy           metrics.Counter
	StaleTakeovers metrics.Counter
	Errors         metrics.Counter
	ErrorKinds     errkind.Counts // Errors by kind (unavailable, timeout, ...)
	Releases       metrics.Counter
	ReleaseErrors  metrics.Counter
	Heartbeats     metrics.Counter // acknowledged heartbeat writes
	HeartbeatErrs  metrics.Counter
	StaleSpeakers  metrics.Counter // speakers whose own heartbeat lapsed for a TTL

	Acquire        metrics.Histogram // claim insert → decision (≈ Δt + 2 quorum RTTs)
	ClaimWrite     metrics.Histogram
	VerifyRead     metrics.Histogram
	HeartbeatWrite metrics.Histogram
}

// run holds the state of one execution.
type run struct {
	cfg   config.RunConfig
	deps  Deps
	log   *slog.Logger
	start time.Time

	participants []*participant
	rooms        map[string][]*participant

	telStats *telemetry.Stats
	writer   *telemetry.Writer
	acct     *accounting.Accounting
	floor    floorStats

	turnsDone   metrics.Counter
	speakErrors metrics.Counter

	mu      sync.Mutex
	winners map[string]map[int][]string // room → turn → users that won it
}

// Run executes one participant run to completion (duration elapsed or ctx
// canceled) and returns its summary. It never returns before every goroutine
// it started has stopped and pending writes were flushed or timed out.
func Run(ctx context.Context, cfg config.RunConfig, deps Deps, log *slog.Logger) (*Summary, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.Validate(); err != nil {
		return nil, err
	}
	if cfg.RunId == "" {
		cfg.RunId = uuid.NewString()
	}
	if cfg.Seed == 0 {
		cfg.Seed = time.Now().UnixNano()
	}
	startAt, _ := cfg.StartTime() // validated above
	if !startAt.IsZero() && time.Until(startAt) < -time.Second {
		return nil, fmt.Errorf("start-at %s is already in the past", startAt.Format(time.RFC3339))
	}
	if cfg.TestMode == "skew" && cfg.ClockOffset == 0 {
		cfg.ClockOffset = int(skewDefault / time.Millisecond)
	}
	log = log.With("run_id", cfg.RunId, "client_id", cfg.ClientId)

	r := &run{
		cfg:      cfg,
		deps:     deps,
		log:      log,
		rooms:    make(map[string][]*participant),
		telStats: telemetry.NewStats(),
		winners:  make(map[string]map[int][]string),
	}
	r.acct = accounting.New(deps.Accounting, counterWindow, floorOpTimeout)
	r.writer = telemetry.NewWriter(deps.Telemetry, telemetry.WriterConfig{
		BatchFrames:  cfg.BatchFrames,
		BatchWait:    time.Duration(cfg.BatchMs) * time.Millisecond,
		QueueDepth:   min(max(cfg.Rooms*cfg.UserPerRoom*cfg.Freq/2, 1024), 1<<16), // ≈0.5 s of frames
		Workers:      writerWorkers,
		WriteTimeout: telemetryWrite,
		DrainTimeout: drainTimeout,
	}, r.telStats)
	if err := r.buildParticipants(); err != nil {
		return nil, err
	}

	// Clients of a multi-machine run wait for the shared start, so their
	// telemetry overlaps and, in races/collision, their beats line up.
	r.start = time.Now()
	if wait := time.Until(startAt); wait > 0 {
		log.Info("Waiting for the shared start", "start_at", startAt.UTC().Format(time.RFC3339Nano), "wait", wait.Round(time.Millisecond))
		if !sleepCtx(ctx, wait) {
			return nil, ctx.Err()
		}
		r.start = startAt
	}

	duration := time.Duration(cfg.Duration) * time.Second
	runCtx, cancelRun := context.WithDeadline(ctx, r.start.Add(duration))
	defer cancelRun()
	// Final releases, ledger rows and counter flushes still go out after the
	// run ends, bounded by drainTimeout.
	drainCtx, cancelDrain := context.WithDeadline(context.WithoutCancel(ctx), r.start.Add(duration+drainTimeout))
	defer cancelDrain()

	log.Info("Run starting", "mode", cfg.TestMode, "rooms", cfg.Rooms, "users_per_room", cfg.UserPerRoom,
		"freq", cfg.Freq, "duration_s", cfg.Duration, "seed", cfg.Seed, "clock_offset_ms", cfg.ClockOffset)

	// Telemetry path: scheduler → writer queue → batches → store.
	writerDone := make(chan struct{})
	go func() {
		if err := r.writer.Run(drainCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("Telemetry writer stopped with an error", "error", err)
		}
		close(writerDone)
	}()

	acctCtx, stopAcct := context.WithCancel(drainCtx)
	acctDone := make(chan struct{})
	go func() { r.acct.Run(acctCtx, drainCtx); close(acctDone) }()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); r.schedule(runCtx) }()
	for _, p := range r.participants {
		wg.Add(1)
		go func() { defer wg.Done(); r.participate(runCtx, drainCtx, p) }()
	}

	wg.Wait()        // scheduler and participants stopped; speakers released
	r.writer.Close() // the writer flushes what is queued
	<-writerDone
	stopAcct() // final counter flush
	<-acctDone
	ended := time.Now()

	status := "done"
	if ctx.Err() != nil {
		status = "cancelled"
	}
	sum := r.summary(status, ended)
	log.Info("Run finished", "status", status, "elapsed_s", sum.ElapsedS,
		"frames_generated", sum.Telemetry.Generated, "frames_acked", sum.Telemetry.Acked,
		"frames_dropped", sum.Telemetry.DroppedQueue, "turns", sum.Floor.TurnsCompleted,
		"multi_winner_turns", sum.Correctness.MultiWinnerTurns)
	return sum, nil
}

func (r *run) buildParticipants() error {
	offsetMax := time.Duration(r.cfg.ClockOffset) * time.Millisecond
	floor := timedFloorStore{Store: r.deps.Floor, s: &r.floor}
	hbStore := timedHeartbeatStore{HeartbeatStore: r.deps.Heartbeats, s: &r.floor}
	client := clientTag(r.cfg.ClientId)
	for ri := range r.cfg.Rooms {
		room := fmt.Sprintf("room-%03d", ri)
		for ui := range r.cfg.UserPerRoom {
			// User ids carry the run tag and the client: clients sharing a
			// run id meet in the same rooms (room ids depend on the run only)
			// but never play the same user, and their random streams differ.
			user := fmt.Sprintf("%s-u%03d-%03d", client, ri, ui)
			p := &participant{
				room:      roomID(r.cfg.RunId, room),
				user:      userID(r.cfg.RunId, user),
				moderator: r.cfg.TestMode == "fairness" && ui == 0,
				frameRng:  seededRand(r.cfg.Seed, room, user, "frames"),
				rng:       seededRand(r.cfg.Seed, room, user, "behaviour"),
			}
			if offsetMax > 0 {
				// Uniform in [-offset, +offset], deterministic per seed.
				p.offset = uniform(p.rng, -offsetMax, offsetMax+1)
			}
			p.arb = arbiter.New(floor, arbiter.Config{
				Window:     time.Duration(r.cfg.DelayMs) * time.Millisecond,
				TopK:       max(64, 2*r.cfg.UserPerRoom),
				StaleAfter: staleAfter,
			}, arbiter.OffsetClock{Offset: p.offset})
			hb, err := arbiter.NewHeartbeater(hbStore, arbiter.HeartbeatConfig{
				Interval: heartbeatEvery,
				TTL:      heartbeatTTL,
				SeenAt:   p.now, // informational column carries the skewed clock
				OnStale:  func(arbiter.StaleEvent) { r.floor.StaleSpeakers.Inc() },
			})
			if err != nil {
				return err
			}
			p.hb = hb
			r.acct.Register(p.room, p.user)
			r.participants = append(r.participants, p)
			r.rooms[p.room] = append(r.rooms[p.room], p)
		}
	}
	return nil
}

// Room and user ids are prefixed with a short run tag: rooms are run-scoped
// (PROJECT.md §14 Q1), so every run starts at turn 1 in fresh partitions.
func runTag(runID string) string {
	tag := strings.ReplaceAll(runID, "-", "")
	if len(tag) > 8 {
		tag = tag[:8]
	}
	return tag
}
func roomID(runID, room string) string { return runTag(runID) + "-" + room }

// clientTag makes a client id safe and short enough for a user id: letters,
// digits, '-' and '_' are kept, anything else becomes '_'.
func clientTag(clientID string) string {
	if clientID == "" {
		return "c"
	}
	b := []byte(clientID)
	for i, c := range b {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_'
		if !ok {
			b[i] = '_'
		}
	}
	if len(b) > 24 {
		b = b[:24]
	}
	return string(b)
}
func userID(runID, user string) string { return runTag(runID) + "-" + user }

// schedule is the single process-wide tick (US-010): every tick emits one frame
// per participant. Ticks the ticker could not deliver on time are counted.
func (r *run) schedule(ctx context.Context) {
	interval := time.Second / time.Duration(r.cfg.Freq)
	t := time.NewTicker(interval)
	defer t.Stop()
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			expected := uint64(time.Since(start) / interval)
			if got := r.telStats.TicksGenerated.Load(); expected > got {
				r.telStats.TicksDropped.Add(expected - got)
			}
			return
		case tick := <-t.C:
			r.telStats.TicksGenerated.Add(1)
			for _, p := range r.participants {
				r.telStats.Generated.Add(1)
				r.writer.Submit(p.frame(tick)) // never blocks; a full queue drops and counts
			}
		}
	}
}

// participate runs one participant's floor-control loop.
func (r *run) participate(ctx, drainCtx context.Context, p *participant) {
	users := r.cfg.UserPerRoom
	switch r.cfg.TestMode {
	case "races", "collision":
		r.raceLoop(ctx, drainCtx, p)
	case "fairness":
		// Everyone wants the floor most of the time: contention is constant and
		// the tier rule decides who gets it.
		r.thinkLoop(ctx, drainCtx, p, time.Duration(users)*100*time.Millisecond)
	default: // random, skew, scale, failure: baseline mixed traffic
		r.thinkLoop(ctx, drainCtx, p, time.Duration(users)*300*time.Millisecond)
	}
}

func (r *run) tier(p *participant) int {
	mine, mean := r.acct.SpeakingMs(p.room, p.user)
	return arbiter.Tier(p.moderator, mine, mean)
}

// attempt runs one claim attempt and records its outcome. won reports a turn
// the caller now holds; busy/lost/error all return false.
func (r *run) attempt(ctx context.Context, p *participant, claimTS int64) (arbiter.Outcome, bool) {
	r.floor.Attempts.Inc()
	out, err := p.arb.Acquire(ctx, arbiter.Request{
		RoomID: p.room, UserID: p.user, PriorityTier: r.tier(p), ClaimTS: claimTS,
	})
	if out.StaleTakeover {
		r.floor.StaleTakeovers.Inc()
	}
	switch {
	case errors.Is(err, arbiter.ErrFloorBusy):
		r.floor.Busy.Inc()
		r.acct.Count(p.room, p.user, 0, 1, 0) // tried to interrupt a live speaker
		return out, false
	case err != nil:
		if ctx.Err() == nil {
			r.floor.Errors.Inc()
			r.floor.ErrorKinds.Add(err)
			r.log.Debug("Claim attempt failed", "room_id", p.room, "user_id", p.user, "error", err)
		}
		return out, false
	}
	r.floor.Acquire.Observe(out.Acquire)
	if out.Status == domain.ClaimSpeaking {
		r.floor.Wins.Inc()
		return out, true
	}
	r.floor.Losses.Inc()
	r.acct.Count(p.room, p.user, 0, 0, 1) // queued by the arbiter
	return out, false
}

// thinkLoop: idle for an exponential think time, then try to take the floor;
// when busy or queued, retry a few times before going back to idle.
func (r *run) thinkLoop(ctx, drainCtx context.Context, p *participant, thinkMean time.Duration) {
	for sleepCtx(ctx, expDuration(p.rng, thinkMean)) {
		for try := 0; try < 4 && ctx.Err() == nil; try++ {
			out, won := r.attempt(ctx, p, 0) // claim_ts from the participant's clock
			if won {
				r.speak(ctx, drainCtx, p, out, uniform(p.rng, minSpeak, maxSpeak))
				break
			}
			sleepCtx(ctx, uniform(p.rng, 100*time.Millisecond, 400*time.Millisecond))
		}
	}
}

// raceLoop: all participants of a room fire on a shared beat with a 2–15 ms
// spread (A2). In collision mode they also share one claim_ts, so ordering
// falls through to user_id.
func (r *run) raceLoop(ctx, drainCtx context.Context, p *participant) {
	period := time.Duration(r.cfg.DelayMs)*time.Millisecond + 2*time.Second
	speakMax := period - 500*time.Millisecond
	for beat := 1; ; beat++ {
		onset := r.start.Add(time.Duration(beat) * period)
		jitter := 2*time.Millisecond + time.Duration(p.rng.Int64N(int64(raceOnsetSpread)))
		if !sleepCtx(ctx, time.Until(onset.Add(jitter))) {
			return
		}
		var claimTS int64 // 0: the arbiter stamps it with the participant's clock
		if r.cfg.TestMode == "collision" {
			claimTS = onset.Add(p.offset).UnixMicro()
		}
		if out, won := r.attempt(ctx, p, claimTS); won {
			r.speak(ctx, drainCtx, p, out, min(uniform(p.rng, minSpeak, maxSpeak), speakMax))
		}
	}
}

// speak holds the floor: heartbeat every 500 ms (TTL 2 s), speak for d, then
// release (no DELETE), write the ledger row and the aggregated counters. If the
// run ends mid-turn the release still happens, using drainCtx.
func (r *run) speak(ctx, drainCtx context.Context, p *participant, won arbiter.Outcome, d time.Duration) {
	r.recordWinner(p.room, won.TurnSeq, p.user)
	p.turnFrames.Store(0)
	p.speaking.Store(true)
	began := time.Now()

	beat := p.hb.Start(ctx, arbiter.HeartbeatKey{RoomID: p.room, TurnSeq: won.TurnSeq, UserID: p.user})
	sleepCtx(ctx, d)
	p.speaking.Store(false)
	beat.Stop()
	spoke := time.Since(began)
	st := beat.Stats()
	r.floor.Heartbeats.Add(int64(st.Acked))
	r.floor.HeartbeatErrs.Add(int64(st.Failed))

	relCtx, cancel := context.WithTimeout(drainCtx, floorOpTimeout)
	err := p.arb.Release(relCtx, won)
	cancel()
	if err != nil {
		r.floor.ReleaseErrors.Inc()
		r.speakErrors.Inc()
		r.log.Warn("Release failed", "room_id", p.room, "user_id", p.user, "turn_seq", won.TurnSeq, "error", err)
	} else {
		r.floor.Releases.Inc()
	}
	if err := r.acct.RecordTurn(drainCtx, p.room, p.user, spoke); err != nil {
		r.speakErrors.Inc()
		r.log.Warn("Ledger write failed", "room_id", p.room, "user_id", p.user, "turn_seq", won.TurnSeq, "error", err)
	}
	r.acct.Count(p.room, p.user, p.turnFrames.Swap(0), 0, 0)
	r.turnsDone.Inc()
}

// recordWinner feeds the in-process A2 oracle: more than one winner for the
// same room and turn is a correctness violation.
func (r *run) recordWinner(room string, turn int, user string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.winners[room] == nil {
		r.winners[room] = make(map[int][]string)
	}
	r.winners[room][turn] = append(r.winners[room][turn], user)
	if n := len(r.winners[room][turn]); n > 1 {
		r.log.Error("Multiple winners for one turn", "room_id", room, "turn_seq", turn, "winners", r.winners[room][turn])
	}
}

var errNoDeps = errors.New("runtime: missing storage dependency")

// Validate checks that every back end is set.
func (d Deps) Validate() error {
	if d.Telemetry == nil || d.Floor == nil || d.Heartbeats == nil || d.Accounting == nil {
		return errNoDeps
	}
	return nil
}
