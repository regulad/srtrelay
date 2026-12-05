package timesync

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/voc/srtrelay/relay"
)

// Config tunes alignment, zero values take the defaults
type Config struct {
	// Headroom is extra delay given to the slowest stream, so that a stream that starts later
	// and is up to this much slower can be aligned without pausing the others
	Headroom time.Duration
	// Tolerance is how far a stream may drift from the others before its delay is corrected
	Tolerance time.Duration
	// MaxDelay is the longest a stream is held back
	MaxDelay time.Duration
	// Timeout is how long a stream may go without usable time stamps before a warning says so
	Timeout time.Duration
	// MaxClockOffset is how far a stream's latency, from capture by its time stamps to
	// presentation by the relay's clock, may be before the stream is dropped
	MaxClockOffset time.Duration
}

// Defaults for Config fields left at zero
const (
	DefaultHeadroom       = 100 * time.Millisecond
	DefaultTolerance      = 50 * time.Millisecond
	DefaultMaxDelay       = 5 * time.Second
	DefaultTimeout        = 3 * time.Second
	DefaultMaxClockOffset = 10 * time.Second
)

const (
	// evaluateInterval is how often the Manager updates the delays
	evaluateInterval = 200 * time.Millisecond
	// driftStrikes is how many evaluations in a row a stream must be out of tolerance before
	// its delay is corrected
	driftStrikes = 5
	// settle is how long the first usable streams pass through, so that streams started
	// together are aligned together
	settle = time.Second
)

// streamState is a state of a stream: a short name, which Statistics reports, and the message the
// log reports
type streamState struct {
	name, msg string
}

func (s streamState) String() string { return s.msg }

// States of a stream
var (
	stateWaiting     = streamState{"waiting", "passing through, waiting for time stamps"}
	stateNoStamps    = streamState{"no_stamps", "passing through, no MISB ST 0604 time stamps"}
	stateNoClock     = streamState{"no_clock", "passing through, time stamps without a PCR to time them by"}
	stateSettling    = streamState{"settling", "passing through, aligning shortly"}
	stateTooFast     = streamState{"too_fast", "passing through, further ahead of the aligned streams than maxDelay"}
	stateTooSlow     = streamState{"too_slow", "passing through, raising the others' delay to align it would exceed maxDelay"}
	stateAligned     = streamState{"aligned", "aligned"}
	stateStale       = streamState{"stale", "aligned, no recent time stamps"}
	stateDrifting    = streamState{"drifting", "aligned, drifting"}
	stateUncorrected = streamState{"uncorrected", "aligned, drifting further than maxDelay allows to correct"}
	stateDropped     = streamState{"dropped", "dropped, time stamps too far from the relay's clock"}
)

// ErrClockOffset is returned for a stream whose time stamps are too far from the relay's clock
var ErrClockOffset = errors.New("time stamps too far from the relay's clock")

// delaySetter is the part of a DelayLine the Manager controls
type delaySetter interface {
	SetDelay(time.Duration)
}

// Stream is a published stream that the Manager follows
type Stream struct {
	name    string
	m       *Manager
	tracker *Tracker
	line    *DelayLine
	setter  delaySetter
	dropped atomic.Bool

	// guarded by m.mu
	aligned bool
	delay   time.Duration
	err     time.Duration // offset from the aligned streams at the last evaluation
	strikes int
	state   streamState
	snap    Snapshot
}

// Manager aligns the streams that carry time stamps, and passes the others through
type Manager struct {
	cfg Config
	log *slog.Logger

	mu         sync.Mutex
	streams    map[string]*Stream
	firstReady time.Time
}

// NewManager creates a Manager
func NewManager(cfg Config) *Manager {
	for _, f := range []struct {
		v   *time.Duration
		def time.Duration
	}{
		{&cfg.Headroom, DefaultHeadroom},
		{&cfg.Tolerance, DefaultTolerance},
		{&cfg.MaxDelay, DefaultMaxDelay},
		{&cfg.Timeout, DefaultTimeout},
		{&cfg.MaxClockOffset, DefaultMaxClockOffset},
	} {
		if *f.v == 0 {
			*f.v = f.def
		}
	}
	return &Manager{
		cfg:     cfg,
		log:     slog.With("component", "timesync"),
		streams: make(map[string]*Stream),
	}
}

// Add follows a published stream whose packets go to out. The stream passes straight through
// until it can be aligned. Close closes out.
func (m *Manager) Add(name string, out chan<- *relay.Buffer) *Stream {
	line := NewDelayLine(out)
	s := m.add(name, NewTracker(), line)
	s.line = line
	return s
}

func (m *Manager) add(name string, tracker *Tracker, setter delaySetter) *Stream {
	s := &Stream{name: name, m: m, tracker: tracker, setter: setter, state: stateWaiting}
	m.mu.Lock()
	m.streams[name] = s
	m.mu.Unlock()
	return s
}

// Write passes a packet that arrived at a time on, taking over the reference to buf. It returns
// ErrClockOffset once the stream has been dropped.
func (s *Stream) Write(buf *relay.Buffer, at time.Time) error {
	if s.dropped.Load() {
		buf.Release()
		return ErrClockOffset
	}
	s.tracker.Write(buf.Bytes(), at)
	s.line.Push(buf, at)
	return nil
}

// Close stops following the stream and closes its output
func (s *Stream) Close() {
	s.m.mu.Lock()
	if s.m.streams[s.name] == s {
		delete(s.m.streams, s.name)
	}
	s.m.mu.Unlock()
	if s.line != nil {
		s.line.Close()
	}
}

func (s *Stream) setDelay(d time.Duration) {
	s.delay, s.aligned = d, true
	s.strikes = 0
	if s.setter != nil {
		s.setter.SetDelay(d)
	}
}

// report sets a stream's state, logging it if it changed
func (m *Manager) report(s *Stream, level slog.Level, state streamState, args ...any) {
	if s.state == state {
		return
	}
	s.state = state
	m.log.Log(context.Background(), level, state.msg, append([]any{"stream", s.name}, args...)...)
}

// StreamStatistics is a stream's alignment as of the Manager's last evaluation
type StreamStatistics struct {
	Name string
	// State is the stream's state, such as "aligned", "no_stamps" or "dropped"
	State string
	// Latency is from capture, by the stream's time stamps, to presentation, by the relay's
	// clock, if HasLatency
	Latency    time.Duration
	HasLatency bool
	// Delay is how long the relay holds the stream back
	Delay time.Duration
	// Offset is how far the stream is from the other aligned streams, if Aligned
	Offset  time.Duration
	Aligned bool
}

// Statistics reports the alignment of every stream, sorted by name
func (m *Manager) Statistics() []StreamStatistics {
	m.mu.Lock()
	defer m.mu.Unlock()
	stats := make([]StreamStatistics, 0, len(m.streams))
	for _, name := range slices.Sorted(maps.Keys(m.streams)) {
		s := m.streams[name]
		stats = append(stats, StreamStatistics{
			Name:       name,
			State:      s.state.name,
			Latency:    s.snap.Latency,
			HasLatency: s.snap.Ready(),
			Delay:      s.delay,
			Offset:     s.err,
			Aligned:    s.aligned,
		})
	}
	return stats
}

// Run updates the delays until ctx is done
func (m *Manager) Run(ctx context.Context) {
	ticker := time.NewTicker(evaluateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.Evaluate(now)
		}
	}
}

// Evaluate updates the delays from the trackers' current state
func (m *Manager) Evaluate(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var aligned, waiting []*Stream
	for _, name := range slices.Sorted(maps.Keys(m.streams)) {
		s := m.streams[name]
		if s.dropped.Load() {
			continue
		}
		s.snap = s.tracker.Snapshot()
		if !s.snap.Ready() {
			if s.aligned {
				m.report(s, slog.LevelWarn, stateStale)
			} else if !s.snap.Since.IsZero() && now.Sub(s.snap.Since) >= m.cfg.Timeout {
				if s.snap.HasLast {
					m.report(s, slog.LevelWarn, stateNoClock)
				} else {
					m.report(s, slog.LevelWarn, stateNoStamps)
				}
			}
			continue
		}
		latency := s.snap.Latency
		if latency > m.cfg.MaxClockOffset || latency < -m.cfg.MaxClockOffset {
			s.dropped.Store(true)
			m.report(s, slog.LevelWarn, stateDropped, "latency", latency, "maxClockOffset", m.cfg.MaxClockOffset)
			continue
		}
		if s.aligned {
			if s.state == stateStale {
				m.report(s, slog.LevelInfo, stateAligned, "delay", s.delay)
			}
			aligned = append(aligned, s)
		} else {
			waiting = append(waiting, s)
		}
	}

	if len(aligned) == 0 {
		if len(waiting) == 0 {
			m.firstReady = time.Time{}
			return
		}
		if m.firstReady.IsZero() {
			m.firstReady = now
		}
		if now.Sub(m.firstReady) < settle {
			for _, s := range waiting {
				s.state = stateSettling
			}
			return
		}
	}
	aligned = m.join(waiting, aligned)
	m.checkDrift(aligned)
}

// raise adds to the delay of streams, if none would exceed the maximum
func (m *Manager) raise(streams []*Stream, by time.Duration) bool {
	for _, s := range streams {
		if s.delay+by > m.cfg.MaxDelay {
			return false
		}
	}
	for _, s := range streams {
		s.setDelay(s.delay + by)
	}
	return true
}

// join aligns streams to the aligned ones, or to each other if none are
func (m *Manager) join(waiting, aligned []*Stream) []*Stream {
	if len(waiting) == 0 {
		return aligned
	}
	// the slowest first, so that the others' delay is raised at most once
	slices.SortFunc(waiting, func(a, b *Stream) int { return cmp.Compare(b.snap.Latency, a.snap.Latency) })

	// target is the latency every aligned stream has with its delay
	target := waiting[0].snap.Latency + m.cfg.Headroom
	if len(aligned) > 0 {
		v := make([]time.Duration, 0, len(aligned))
		for _, s := range aligned {
			v = append(v, s.snap.Latency+s.delay)
		}
		target = median(v)
	}

	for _, s := range waiting {
		delay := target - s.snap.Latency
		if delay < 0 {
			// slower than the aligned streams: hold them back further, keeping the headroom
			by := m.cfg.Headroom - delay
			if !m.raise(aligned, by) {
				m.report(s, slog.LevelWarn, stateTooSlow, "behind", -delay)
				continue
			}
			m.log.Warn("raised the delay of the aligned streams to align a slower one", "stream", s.name, "by", by)
			target += by
			delay = m.cfg.Headroom
		}
		if delay > m.cfg.MaxDelay {
			m.report(s, slog.LevelWarn, stateTooFast, "ahead", delay)
			continue
		}
		s.setDelay(delay)
		m.report(s, slog.LevelInfo, stateAligned, "delay", delay, "latency", s.snap.Latency)
		aligned = append(aligned, s)
	}
	return aligned
}

// checkDrift corrects the delays of streams that stay out of tolerance, all from one measurement
func (m *Manager) checkDrift(aligned []*Stream) {
	if len(aligned) < 2 {
		for _, s := range aligned {
			s.err, s.strikes = 0, 0
		}
		return
	}
	outs := make([]time.Duration, 0, len(aligned))
	for _, s := range aligned {
		outs = append(outs, s.snap.Latency+s.delay)
	}
	ref := median(slices.Clone(outs))

	correct := false
	for i, s := range aligned {
		s.err = outs[i] - ref
		if s.err <= m.cfg.Tolerance && s.err >= -m.cfg.Tolerance {
			s.strikes = 0
			if s.state == stateDrifting {
				m.report(s, slog.LevelInfo, stateAligned, "delay", s.delay)
			}
			continue
		}
		s.strikes++
		m.report(s, slog.LevelWarn, stateDrifting, "error", s.err)
		if s.strikes >= driftStrikes {
			correct = true
		}
	}
	if !correct {
		return
	}

	delays := make([]time.Duration, len(aligned))
	var lowest time.Duration
	for i, s := range aligned {
		delays[i] = s.delay
		if s.strikes >= driftStrikes {
			delays[i] -= s.err
		}
		lowest = min(lowest, delays[i])
	}
	for i, s := range aligned {
		// a negative delay can't be applied: hold every stream back further instead
		delays[i] -= lowest
		if delays[i] > m.cfg.MaxDelay {
			m.report(s, slog.LevelWarn, stateUncorrected, "error", s.err)
			return
		}
	}
	for i, s := range aligned {
		if delays[i] == s.delay {
			continue
		}
		s.setDelay(delays[i])
		s.err = 0
		m.report(s, slog.LevelInfo, stateAligned, "delay", delays[i])
	}
}
