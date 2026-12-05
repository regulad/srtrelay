package timesync

import (
	"bytes"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/voc/srtrelay/internal/corpus"
	"github.com/voc/srtrelay/relay"
)

// fakeLine records the delays set on it
type fakeLine struct{ delays []time.Duration }

func (f *fakeLine) SetDelay(d time.Duration) { f.delays = append(f.delays, d) }

// arrival is a stream that reaches the relay: a corpus file whose first PCR arrives at start
type arrival struct {
	name  string
	path  string
	start time.Time
}

func timed(name string, s corpus.Stream, after time.Duration) arrival {
	return arrival{name, s.Path(), corpus.Start.Add(after)}
}

func addArrival(t *testing.T, m *Manager, a arrival) *Stream {
	t.Helper()
	tr := NewTracker()
	feedFile(t, tr, a.path, a.start)
	return m.add(a.name, tr, &fakeLine{})
}

// settled evaluates twice, so that the first usable streams are aligned together
func settled(m *Manager, now time.Time) time.Time {
	m.Evaluate(now)
	now = now.Add(settle)
	m.Evaluate(now)
	return now
}

// checkAligned checks that every aligned stream presents pictures with the same latency
func checkAligned(t *testing.T, m *Manager, names ...string) {
	t.Helper()
	var first time.Duration
	for i, name := range names {
		s := m.streams[name]
		if !s.aligned {
			t.Fatalf("%s isn't aligned: %s", name, s.state)
		}
		out := s.snap.Latency + s.delay
		if i == 0 {
			first = out
		} else if !within(out, first, time.Millisecond) {
			t.Errorf("%s presents with latency %v, %s with %v", name, out, names[0], first)
		}
	}
}

// captureLog sends the default logger's output to a buffer for the test
func captureLog(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

var now0 = corpus.Start.Add(10 * time.Second)

func TestManager_Align(t *testing.T) {
	m := NewManager(Config{})
	for _, a := range []arrival{
		timed("a", corpus.Streams[0], time.Second),
		timed("b", corpus.Streams[1], 1300*time.Millisecond),
		timed("c", corpus.Streams[2], 1100*time.Millisecond),
	} {
		addArrival(t, m, a)
	}
	m.Evaluate(now0)
	if m.streams["a"].aligned {
		t.Fatal("aligned before settling")
	}
	settled(m, now0)
	checkAligned(t, m, "a", "b", "c")

	slowest := DefaultMaxDelay
	for _, s := range m.streams {
		slowest = min(slowest, s.delay)
	}
	if slowest != DefaultHeadroom {
		t.Errorf("slowest stream delayed by %v, want %v", slowest, DefaultHeadroom)
	}
	if got := m.streams["a"].tracker.Snapshot(); !got.Ready() {
		t.Fatal("a not ready")
	}
}

func TestManager_MixedRates(t *testing.T) {
	m := NewManager(Config{})
	addArrival(t, m, timed("a", corpus.Streams[0], time.Second))
	addArrival(t, m, timed("d", corpus.Streams[3], 1200*time.Millisecond)) // 50 fps
	settled(m, now0)
	checkAligned(t, m, "a", "d")
}

func TestManager_Join(t *testing.T) {
	for _, late := range []time.Duration{time.Second, 1500 * time.Millisecond, 4 * time.Second} {
		t.Run(late.String(), func(t *testing.T) {
			m := NewManager(Config{})
			addArrival(t, m, timed("a", corpus.Streams[0], time.Second))
			addArrival(t, m, timed("b", corpus.Streams[1], 1300*time.Millisecond))
			now := settled(m, now0)
			target := m.streams["a"].snap.Latency + m.streams["a"].delay
			before := m.streams["a"].delay

			c := addArrival(t, m, timed("c", corpus.Streams[2], late))
			m.Evaluate(now.Add(evaluateInterval))
			checkAligned(t, m, "a", "b", "c")

			raised := m.streams["a"].delay != before
			if want := c.snap.Latency > target; raised != want {
				t.Errorf("delay raised: %v, want %v (latency %v, target %v)", raised, want, c.snap.Latency, target)
			}
		})
	}
}

func TestManager_Drift(t *testing.T) {
	for _, names := range [][]string{{"a", "b"}, {"a", "b", "c"}} {
		t.Run(strings.Join(names, ""), func(t *testing.T) {
			m := NewManager(Config{})
			arrivals := []arrival{
				timed("a", corpus.Streams[0], time.Second),
				timed("b", corpus.Streams[1], 1300*time.Millisecond),
				timed("c", corpus.Streams[2], 1100*time.Millisecond),
			}
			for _, a := range arrivals[:len(names)] {
				addArrival(t, m, a)
			}
			now := settled(m, now0)
			checkAligned(t, m, names...)

			// knock a out of alignment, as a drifting clock would
			m.streams["a"].delay += 200 * time.Millisecond
			for range driftStrikes - 1 {
				now = now.Add(evaluateInterval)
				m.Evaluate(now)
			}
			if m.streams["a"].state != stateDrifting {
				t.Fatalf("a: %s, want %s", m.streams["a"].state, stateDrifting)
			}
			m.Evaluate(now.Add(evaluateInterval))
			checkAligned(t, m, names...)
		})
	}
}

func TestManager_PassThrough(t *testing.T) {
	logs := captureLog(t)
	m := NewManager(Config{})
	a := addArrival(t, m, timed("a", corpus.Streams[0], time.Second))
	u := addArrival(t, m, arrival{"u", corpus.UntimedPath(), corpus.Start.Add(time.Second)})

	now := settled(m, corpus.Start.Add(2*time.Second))
	if !a.aligned || u.aligned {
		t.Fatalf("a aligned %v, u aligned %v", a.aligned, u.aligned)
	}
	if u.state != stateWaiting {
		t.Errorf("u: %s before the timeout, want %s", u.state, stateWaiting)
	}
	for range 10 {
		now = now.Add(evaluateInterval)
		m.Evaluate(now.Add(DefaultTimeout))
	}
	if u.state != stateNoStamps {
		t.Errorf("u: %s, want %s", u.state, stateNoStamps)
	}
	if got := len(u.setter.(*fakeLine).delays); got != 0 {
		t.Errorf("u's delay was set %d times, it should pass straight through", got)
	}
	if n := strings.Count(logs.String(), stateNoStamps.msg); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, logs)
	}
	warned := false
	for line := range strings.SplitSeq(logs.String(), "\n") {
		warned = warned || strings.Contains(line, "level=WARN msg=\""+stateNoStamps.msg+"\"") && strings.Contains(line, "stream=u")
	}
	if !warned {
		t.Errorf("no warning for u:\n%s", logs)
	}

	// time stamps appear later: the stream is aligned
	u.tracker = NewTracker()
	feedFile(t, u.tracker, corpus.Streams[2].Path(), corpus.Start.Add(time.Second))
	m.Evaluate(now.Add(DefaultTimeout + evaluateInterval))
	checkAligned(t, m, "a", "u")
}

func TestManager_ClockOffset(t *testing.T) {
	logs := captureLog(t)
	m := NewManager(Config{})
	ok := addArrival(t, m, timed("ok", corpus.Streams[0], 5*time.Second))
	late := addArrival(t, m, timed("late", corpus.Streams[0], 20*time.Second))
	early := addArrival(t, m, timed("early", corpus.Streams[0], -20*time.Second))
	settled(m, now0)

	if ok.dropped.Load() {
		t.Error("dropped a stream within maxClockOffset")
	}
	for _, s := range []*Stream{late, early} {
		if !s.dropped.Load() || s.state != stateDropped {
			t.Errorf("%s: dropped %v, %s", s.name, s.dropped.Load(), s.state)
		}
		pool := relay.NewBufferPool(4)
		if err := s.Write(pool.Get(), now0); err != ErrClockOffset {
			t.Errorf("%s: Write returned %v, want ErrClockOffset", s.name, err)
		}
	}
	if n := strings.Count(logs.String(), stateDropped.msg); n != 2 {
		t.Errorf("warned %d times, want twice:\n%s", n, logs)
	}
}

func TestManager_Statistics(t *testing.T) {
	m := NewManager(Config{})
	addArrival(t, m, timed("a", corpus.Streams[0], time.Second))
	addArrival(t, m, timed("b", corpus.Streams[1], 1300*time.Millisecond))
	addArrival(t, m, timed("late", corpus.Streams[0], 20*time.Second))
	addArrival(t, m, arrival{"u", corpus.UntimedPath(), corpus.Start.Add(time.Second)})
	settled(m, now0)

	stats := make(map[string]StreamStatistics)
	var names []string
	for _, st := range m.Statistics() {
		names = append(names, st.Name)
		stats[st.Name] = st
	}
	if want := []string{"a", "b", "late", "u"}; !slices.Equal(names, want) {
		t.Fatalf("streams %v, want %v", names, want)
	}
	for _, name := range []string{"a", "b"} {
		if st := stats[name]; st.State != stateAligned.name || !st.Aligned || !st.HasLatency || st.Delay <= 0 {
			t.Errorf("%s: %+v, want aligned, with a latency and a delay", name, st)
		}
	}
	if a, b := stats["a"], stats["b"]; !within(a.Latency+a.Delay, b.Latency+b.Delay, time.Millisecond) {
		t.Errorf("a presents with latency %v, b with %v", a.Latency+a.Delay, b.Latency+b.Delay)
	}
	if st := stats["late"]; st.State != stateDropped.name || !st.HasLatency || within(st.Latency, 0, DefaultMaxClockOffset) {
		t.Errorf("late: %+v, want dropped, with its latency beyond maxClockOffset", st)
	}
	if st := stats["u"]; st.State != stateNoStamps.name || st.Aligned || st.HasLatency || st.Delay != 0 {
		t.Errorf("u: %+v, want passing through, without a latency", st)
	}
}

func TestManager_MaxDelay(t *testing.T) {
	m := NewManager(Config{MaxDelay: 2 * time.Second})
	fast := addArrival(t, m, timed("fast", corpus.Streams[0], time.Second))
	slow := addArrival(t, m, timed("slow", corpus.Streams[0], 4*time.Second))
	settled(m, now0)
	if !slow.aligned {
		t.Errorf("slow, the slowest, isn't aligned: %s", slow.state)
	}
	if fast.aligned || fast.state != stateTooFast {
		t.Errorf("fast: aligned %v, %s", fast.aligned, fast.state)
	}
}
