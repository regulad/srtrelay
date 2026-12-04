package timesync

import (
	"sync"
	"time"

	"github.com/voc/srtrelay/relay"
)

type queued struct {
	buf *relay.Buffer
	at  time.Time
}

// DelayLine sends a stream's packets a set delay after they arrived, keeping the spacing the
// sender gave them. It starts with no delay, passing packets straight through. A longer delay
// pauses the output; a shorter one sends the packets that became overdue at once, so the output
// stays complete either way.
type DelayLine struct {
	out chan<- *relay.Buffer

	mu     sync.Mutex
	queue  []queued
	delay  time.Duration
	closed bool
	wake   chan struct{}
	done   chan struct{}
}

// NewDelayLine creates a DelayLine that sends to out, and starts it. Close stops it.
func NewDelayLine(out chan<- *relay.Buffer) *DelayLine {
	d := &DelayLine{
		out:  out,
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *DelayLine) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Push queues a packet that arrived at a time, the DelayLine takes over the reference to buf
func (d *DelayLine) Push(buf *relay.Buffer, at time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		buf.Release()
		return
	}
	d.queue = append(d.queue, queued{buf, at})
	d.signal()
}

// SetDelay changes the delay
func (d *DelayLine) SetDelay(delay time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.delay = delay
	d.signal()
}

// Close stops the DelayLine and closes the output. Packets that are due are sent, those it still
// holds back are dropped, so that the stream's name is free again at once.
func (d *DelayLine) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	d.signal()
	d.mu.Unlock()
	<-d.done
}

func (d *DelayLine) run() {
	defer close(d.done)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		d.mu.Lock()
		if d.closed {
			// send what is due, drop what is still held back
			queue, delay := d.queue, d.delay
			d.queue = nil
			d.mu.Unlock()
			now := time.Now()
			for _, q := range queue {
				if !q.at.Add(delay).After(now) {
					d.out <- q.buf
				} else {
					q.buf.Release()
				}
			}
			close(d.out)
			return
		}
		var wait time.Duration = -1
		var buf *relay.Buffer
		if len(d.queue) > 0 {
			wait = time.Until(d.queue[0].at.Add(d.delay))
			if wait <= 0 {
				buf = d.queue[0].buf
				d.queue[0] = queued{}
				d.queue = d.queue[1:]
			}
		}
		d.mu.Unlock()

		if buf != nil {
			d.out <- buf
			continue
		}
		if wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-d.wake:
				timer.Stop()
			}
			continue
		}
		<-d.wake
	}
}
