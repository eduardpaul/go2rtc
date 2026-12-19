package streams

import (
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// mediaTimer is a producer whose source can accept a connection and then give no
// media. Connecting to it isn't a success yet, so an immediate reconnect after each
// session would open sessions in an endless fast loop. Producers without this
// interface reconnect as always: at once after a session.
type mediaTimer interface {
	core.Producer
	// MediaTime returns how long the session was giving media
	MediaTime() time.Duration
}

// stableMedia - a session with this much media resets the backoff
const stableMedia = time.Minute

// partialFailures limits the backoff after a session with some media, because
// somebody could be watching it
const partialFailures = 2

// retryDelays before the reconnect, by the number of failures in a row
var retryDelays = []time.Duration{
	0, 2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second,
}

// All functions below should be called with p.mu locked, except backoff.

// backoff schedules the reconnect after the session of conn has ended by itself.
// Returns false if the reconnect should be done right now.
func (p *Producer) backoff(conn core.Producer, workerID int) bool {
	if _, ok := conn.(mediaTimer); !ok {
		return false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.workerID != workerID {
		return false // reconnect will do nothing
	}

	p.failures++
	p.countMedia(conn)

	delay := p.retryDelay()
	if delay == 0 {
		return false
	}

	log.Debug().Msgf("[streams] failures=%d reconnect after %s to url=%s", p.failures, delay, logURL(p.url))

	p.reconnectAfter(delay, workerID, 0)
	return true
}

// countMedia lowers the number of failures if the session gave media
func (p *Producer) countMedia(conn core.Producer) {
	if conn, ok := conn.(mediaTimer); ok {
		switch media := conn.MediaTime(); {
		case media >= stableMedia:
			p.failures = 0
		case media > 0:
			p.failures = min(p.failures, partialFailures)
		}
	}
}

// logURL hides HomeKit keys from warnings
func logURL(url string) string {
	if strings.HasPrefix(url, "homekit:") {
		url, _, _ = strings.Cut(url, "?")
	}
	return url
}

func (p *Producer) retryDelay() time.Duration {
	return retryDelays[min(p.failures, len(retryDelays)-1)]
}

func (p *Producer) reconnectAfter(delay time.Duration, workerID, retry int) {
	p.wake = func() { p.reconnect(workerID, retry) }
	p.timer = time.AfterFunc(delay, p.wake)
}

// reconnectNow skips the rest of the delay, if there is one
func (p *Producer) reconnectNow() {
	if p.timer != nil && p.timer.Stop() {
		p.timer = nil
		go p.wake()
	}
}

func (p *Producer) stopTimer() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
}
