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
	return m.add(a.name, tr)
}

// checkAligned checks that every named stream is aligned
func checkAligned(t *testing.T, m *Manager, names ...string) {
	t.Helper()
	for _, name := range names {
		if s := m.streams[name]; !s.aligned.Load() {
			t.Errorf("%s isn't aligned: %s", name, s.state)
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

// the corpus streams' arrivals that the tests align: a decoder presents b, the slowest, 800 ms
// after a and 700 ms after c
var arrivals = []arrival{
	timed("a", corpus.Streams[0], time.Second),
	timed("b", corpus.Streams[1], 1300*time.Millisecond),
	timed("c", corpus.Streams[2], 1100*time.Millisecond),
}

func TestManager_Align(t *testing.T) {
	for _, target := range []time.Duration{0, 3 * time.Second} {
		t.Run(target.String(), func(t *testing.T) {
			m := NewManager(Config{TargetLatency: target})
			for _, a := range arrivals {
				addArrival(t, m, a)
			}
			m.Evaluate(now0)
			checkAligned(t, m, "a", "b", "c")
			for _, st := range m.Statistics() {
				if st.Delay <= 0 || st.Latency+st.Delay != m.cfg.TargetLatency {
					t.Errorf("%s: latency %v, delay %v, want them to add up to %v", st.Name, st.Latency, st.Delay, m.cfg.TargetLatency)
				}
			}
		})
	}
}

func TestManager_MixedRates(t *testing.T) {
	m := NewManager(Config{})
	addArrival(t, m, arrivals[0])
	addArrival(t, m, timed("d", corpus.Streams[3], 1200*time.Millisecond)) // 50 fps
	m.Evaluate(now0)
	checkAligned(t, m, "a", "d")
}

func TestManager_PassThrough(t *testing.T) {
	logs := captureLog(t)
	m := NewManager(Config{})
	a := addArrival(t, m, arrivals[0])
	u := addArrival(t, m, arrival{"u", corpus.UntimedPath(), corpus.Start.Add(time.Second)})

	now := corpus.Start.Add(2 * time.Second)
	m.Evaluate(now)
	if !a.aligned.Load() || u.aligned.Load() {
		t.Fatalf("a aligned %v, u aligned %v", a.aligned.Load(), u.aligned.Load())
	}
	if u.state != stateWaiting {
		t.Errorf("u: %s before the timeout, want %s", u.state, stateWaiting)
	}
	for range 10 {
		now = now.Add(evaluateInterval)
		m.Evaluate(now.Add(DefaultTimeout))
	}
	if u.state != stateNoStamps || u.aligned.Load() {
		t.Errorf("u: %s, aligned %v, want %s", u.state, u.aligned.Load(), stateNoStamps)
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
	// a decoder presents stream 0 780 ms after its first PCR arrives
	ok := addArrival(t, m, timed("ok", corpus.Streams[0], 3*time.Second))
	late := addArrival(t, m, timed("late", corpus.Streams[0], 20*time.Second))
	ahead := addArrival(t, m, timed("ahead", corpus.Streams[0], -2*time.Second))
	m.Evaluate(now0)
	m.Evaluate(now0.Add(evaluateInterval))

	// a late stream stays aligned, so that its packets go as soon as they're due, which is as they
	// arrive; one whose time stamps are ahead of the relay's clock passes straight through
	for _, want := range []struct {
		s       *Stream
		aligned bool
		state   streamState
	}{{ok, true, stateAligned}, {late, true, stateLate}, {ahead, false, stateAhead}} {
		if s := want.s; s.aligned.Load() != want.aligned || s.state != want.state {
			t.Errorf("%s: aligned %v, %s; want aligned %v, %s", s.name, s.aligned.Load(), s.state, want.aligned, want.state)
		}
	}
	for _, state := range []streamState{stateLate, stateAhead} {
		if n := strings.Count(logs.String(), state.msg); n != 1 {
			t.Errorf("warned %q %d times, want once:\n%s", state.msg, n, logs)
		}
	}

	// once they arrive in time, both are aligned
	for _, s := range []*Stream{late, ahead} {
		s.tracker = NewTracker()
		feedFile(t, s.tracker, corpus.Streams[0].Path(), corpus.Start.Add(3*time.Second))
	}
	m.Evaluate(now0.Add(2 * evaluateInterval))
	checkAligned(t, m, "late", "ahead")
	for _, s := range []*Stream{late, ahead} {
		if s.state != stateAligned {
			t.Errorf("%s: %s, want %s", s.name, s.state, stateAligned)
		}
	}
}

func TestManager_Statistics(t *testing.T) {
	m := NewManager(Config{})
	addArrival(t, m, arrivals[0])
	addArrival(t, m, arrivals[1])
	addArrival(t, m, timed("late", corpus.Streams[0], 20*time.Second))
	addArrival(t, m, arrival{"u", corpus.UntimedPath(), corpus.Start.Add(time.Second)})
	m.Evaluate(now0)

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
		st := stats[name]
		if st.State != stateAligned.name || !st.HasLatency || st.Delay <= 0 || st.Latency+st.Delay != DefaultTargetLatency {
			t.Errorf("%s: %+v, want aligned, with a latency and a delay that add up to %v", name, st, DefaultTargetLatency)
		}
	}
	if st := stats["late"]; st.State != stateLate.name || !st.HasLatency || st.Delay != 0 || st.Latency <= DefaultTargetLatency {
		t.Errorf("late: %+v, want late, not held back, with its latency beyond targetLatency", st)
	}
	if st := stats["u"]; st.State != stateNoStamps.name || st.HasLatency || st.Delay != 0 {
		t.Errorf("u: %+v, want passing through, without a latency", st)
	}
}

// A stream passes straight through until it is aligned; then its packets are held until they're
// due, and those still held when it closes are dropped
func TestStream_Write(t *testing.T) {
	chunks, err := corpus.Streams[0].Chunks()
	if err != nil {
		t.Fatal(err)
	}
	// the corpus was captured on another day: hold its packets for about an hour once aligned
	m := NewManager(Config{TargetLatency: time.Since(corpus.Start) + time.Hour})
	out := make(chan *relay.Buffer, len(chunks))
	s := m.Add("a", out)

	half := len(chunks) / 2
	start := time.Now().Add(-chunks[half].At)
	writeChunks(s, chunks[:half], start)
	for range half {
		receive(t, out, time.Second) // passed straight through
	}
	m.Evaluate(time.Now())
	if !s.aligned.Load() {
		t.Fatalf("not aligned: %s", s.state)
	}

	writeChunks(s, chunks[half:], start)
	select {
	case buf := <-out:
		buf.Release()
		t.Fatal("a packet was sent before it was due")
	case <-time.After(50 * time.Millisecond):
	}
	s.Close()
	if _, ok := <-out; ok {
		t.Error("output not closed, or a held packet was sent")
	}
}

// A stream later than targetLatency stays aligned, and its packets, due already, go as they arrive
func TestStream_WriteLate(t *testing.T) {
	chunks, err := corpus.Streams[0].Chunks()
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(corpus.Start) < 2*DefaultTargetLatency {
		t.Skip("the corpus is too recent to be late")
	}
	m := NewManager(Config{})
	out := make(chan *relay.Buffer, len(chunks))
	s := m.Add("a", out)

	half := len(chunks) / 2
	start := time.Now().Add(-chunks[half].At)
	writeChunks(s, chunks[:half], start)
	for range half {
		receive(t, out, time.Second)
	}
	m.Evaluate(time.Now())
	if !s.aligned.Load() || s.state != stateLate {
		t.Fatalf("aligned %v, %s; want aligned, %s", s.aligned.Load(), s.state, stateLate)
	}

	writeChunks(s, chunks[half:], start)
	for range len(chunks) - half {
		receive(t, out, time.Second)
	}
	s.Close()
	if _, ok := <-out; ok {
		t.Error("output not closed")
	}
}

// writeChunks writes corpus chunks to a stream, as if its first PCR arrived at start
func writeChunks(s *Stream, chunks []corpus.Chunk, start time.Time) {
	pool := relay.NewBufferPool(corpus.ChunkLen)
	for _, c := range chunks {
		buf := pool.Get()
		copy(buf.Resize(len(c.Data)), c.Data)
		s.Write(buf, start.Add(c.At))
	}
}
