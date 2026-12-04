// Package timesync aligns published streams that carry MISB ST 0604 Precision Time Stamps.
//
// A Tracker follows one stream and measures its latency: how long after a picture was captured,
// by its time stamp, a decoder that receives the stream as it arrives at the relay presents it.
// The presentation time is the picture's PTS mapped onto the local clock through the program
// clock reference, so encoder buffering and differences in mux delay are accounted for. The
// Manager holds each stream back by a DelayLine, by how much less latency it has than the slowest
// stream, so that all streams present pictures captured at the same time together. Packets are
// never modified: each stream's output is its input, shifted in time. A stream without time
// stamps passes straight through.
package timesync

import (
	"slices"
	"sync"
	"time"

	"github.com/voc/srtrelay/misb"
	"github.com/voc/srtrelay/mpegts"
)

const (
	// clockWarmup is how long the PCR offset is measured before presentation times are trusted
	clockWarmup = time.Second
	// clockJump is the largest disagreement between PCR and arrival time that isn't a new clock
	clockJump = time.Second
	// filterBucket and filterBuckets set the window of the PCR offset's minimum filter
	filterBucket  = time.Second
	filterBuckets = 5
	// frameWindow is how much presentation time of time-stamped pictures a tracker keeps
	frameWindow = 5 * time.Second
)

// ticks converts a difference of 90 kHz timestamps to a duration
func ticks(t int64) time.Duration {
	return time.Duration(t) * time.Second / mpegts.TimestampHz
}

// unwrap extends a 33-bit timestamp to the value nearest to ref
func unwrap(ts uint64, ref int64) int64 {
	d := (int64(ts) - ref) % mpegts.TimestampWrap
	if d > mpegts.TimestampWrap/2 {
		d -= mpegts.TimestampWrap
	} else if d < -mpegts.TimestampWrap/2 {
		d += mpegts.TimestampWrap
	}
	return ref + d
}

// minFilter tracks the minimum of a value over the last filterBuckets buckets of time
type minFilter struct {
	buckets [filterBuckets]struct {
		start time.Time
		min   time.Duration
		set   bool
	}
	idx int
}

func (f *minFilter) add(now time.Time, v time.Duration) {
	b := &f.buckets[f.idx]
	if b.set && now.Sub(b.start) >= filterBucket {
		f.idx = (f.idx + 1) % filterBuckets
		b = &f.buckets[f.idx]
		b.set = false
	}
	if !b.set {
		b.start, b.min, b.set = now, v, true
	} else if v < b.min {
		b.min = v
	}
}

func (f *minFilter) value() (time.Duration, bool) {
	var v time.Duration
	found := false
	for _, b := range f.buckets {
		if b.set && (!found || b.min < v) {
			v, found = b.min, true
		}
	}
	return v, found
}

// pcrClock maps the stream's program clock onto the local clock. Packets that waited least,
// those whose arrival time minus PCR is smallest, show the offset with the least jitter.
type pcrClock struct {
	valid     bool
	origin    time.Time // arrival of the first PCR
	originPCR int64
	lastPCR   int64 // unwrapped
	lastAt    time.Time
	offset    minFilter
}

// add returns false when the PCR starts a new clock
func (c *pcrClock) add(pcr uint64, at time.Time, discontinuity bool) bool {
	if c.valid && !discontinuity {
		ext := unwrap(pcr, c.lastPCR)
		jump := ticks(ext-c.lastPCR) - at.Sub(c.lastAt)
		if jump < clockJump && jump > -clockJump {
			c.lastPCR, c.lastAt = ext, at
			c.offset.add(at, at.Sub(c.origin)-ticks(ext-c.originPCR))
			return true
		}
	}
	*c = pcrClock{valid: true, origin: at, originPCR: int64(pcr), lastPCR: int64(pcr), lastAt: at}
	c.offset.add(at, 0)
	return false
}

// presented maps an unwrapped timestamp onto the local clock
func (c *pcrClock) presented(ts int64) (time.Time, bool) {
	offset, ok := c.offset.value()
	if !c.valid || !ok || c.lastAt.Sub(c.origin) < clockWarmup {
		return time.Time{}, false
	}
	return c.origin.Add(ticks(ts-c.originPCR) + offset), true
}

type frame struct {
	captured time.Time
	pts      int64 // unwrapped
}

// Tracker follows the time stamps and clock of one MPEG-TS stream
type Tracker struct {
	mu      sync.Mutex
	demux   *mpegts.VideoDemuxer
	at      time.Time // arrival time of the data being read
	since   time.Time // arrival time of the first data
	clock   pcrClock
	frames  []frame
	last    misb.Timestamp
	hasLast bool
}

// NewTracker creates a Tracker
func NewTracker() *Tracker {
	t := &Tracker{}
	t.demux = mpegts.NewVideoDemuxer()
	t.demux.OnPCR = t.onPCR
	t.demux.OnAccessUnit = t.onAccessUnit
	return t
}

// Write reads stream data that arrived at a time
func (t *Tracker) Write(data []byte, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.at = at
	if t.since.IsZero() {
		t.since = at
	}
	_, _ = t.demux.Write(data)
}

func (t *Tracker) onPCR(pcr uint64, discontinuity bool) {
	if !t.clock.add(pcr, t.at, discontinuity) {
		t.frames = t.frames[:0]
	}
}

func (t *Tracker) onAccessUnit(au *mpegts.AccessUnit) {
	codec := misb.H264
	if au.StreamType == mpegts.StreamTypeH265 {
		codec = misb.H265
	}
	ts, ok := misb.FromAccessUnit(codec, au.Data)
	if !ok {
		return
	}
	t.last, t.hasLast = ts, true
	if ts.Discontinuity() {
		t.frames = t.frames[:0]
	}
	if !au.HasPTS || !t.clock.valid {
		return
	}

	pts := unwrap(au.PTS, t.clock.lastPCR)
	horizon := pts - int64(frameWindow/time.Second)*mpegts.TimestampHz
	kept := t.frames[:0]
	for _, f := range t.frames {
		if f.pts >= horizon {
			kept = append(kept, f)
		}
	}
	t.frames = append(kept, frame{captured: ts.Time(), pts: pts})
}

// Snapshot is what a Tracker knows about its stream
type Snapshot struct {
	// Latency is the median time from capture to presentation of the recent pictures, if Ready
	Latency time.Duration
	// Last is the most recent time stamp read, if HasLast
	Last    misb.Timestamp
	HasLast bool
	// Since is when the stream's first data arrived, zero before any
	Since time.Time

	ready bool
}

// Ready reports whether the snapshot has a latency
func (s Snapshot) Ready() bool {
	return s.ready
}

// Snapshot returns the stream's current latency
func (t *Tracker) Snapshot() Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := Snapshot{Last: t.last, HasLast: t.hasLast, Since: t.since}
	latencies := make([]time.Duration, 0, len(t.frames))
	for _, f := range t.frames {
		if presented, ok := t.clock.presented(f.pts); ok {
			latencies = append(latencies, presented.Sub(f.captured))
		}
	}
	if len(latencies) > 0 {
		s.Latency, s.ready = median(latencies), true
	}
	return s
}

// median sorts v and returns its median
func median(v []time.Duration) time.Duration {
	slices.Sort(v)
	n := len(v)
	if n%2 == 1 {
		return v[n/2]
	}
	return (v[n/2-1] + v[n/2]) / 2
}
