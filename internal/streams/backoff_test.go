package streams

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

var testMedia = []*core.Media{{
	Kind:      core.KindVideo,
	Direction: core.DirectionRecvonly,
	Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
}}

// plainConn is a producer with a session that ends by itself after session time
type plainConn struct {
	core.Connection
	session time.Duration
	done    chan struct{}
	once    sync.Once
}

func (c *plainConn) Start() error {
	select {
	case <-time.After(c.session):
	case <-c.done:
	}
	return nil
}

func (c *plainConn) Stop() error {
	c.once.Do(func() { close(c.done) })
	return c.Connection.Stop()
}

// mediaConn is the same producer which knows its media time
type mediaConn struct {
	*plainConn
	media time.Duration
}

func (c *mediaConn) MediaTime() time.Duration { return c.media }

type camera struct {
	mu    sync.Mutex
	dials []time.Time
	media time.Duration
	err   error
	plain bool
}

func (c *camera) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.dials)
}

func (c *camera) set(media time.Duration, err error) {
	c.mu.Lock()
	c.media, c.err = media, err
	c.mu.Unlock()
}

func (c *camera) dial(string) (core.Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.dials = append(c.dials, time.Now())
	if c.err != nil {
		return nil, c.err
	}
	conn := &plainConn{
		Connection: core.Connection{Medias: testMedia},
		session:    5 * time.Millisecond,
		done:       make(chan struct{}),
	}
	if c.plain {
		return conn, nil
	}
	return &mediaConn{plainConn: conn, media: c.media}, nil
}

type viewer struct {
	core.Connection
}

func (v *viewer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, codec)
	sender.Handler = func(*core.Packet) {}
	sender.HandleRTP(track)
	v.Senders = append(v.Senders, sender)
	return nil
}

func newViewer() *viewer {
	return &viewer{Connection: core.Connection{Medias: []*core.Media{{
		Kind:      core.KindVideo,
		Direction: core.DirectionSendonly,
		Codecs:    []*core.Codec{{Name: core.CodecH264}},
	}}}}
}

func testStream(t *testing.T, cam *camera, delays ...time.Duration) *Stream {
	old := retryDelays
	retryDelays = delays
	HandleFunc("backoff", cam.dial)
	stream := NewStream("backoff:camera")
	t.Cleanup(func() {
		stream.mu.Lock()
		for _, prod := range stream.producers {
			prod.stop()
		}
		stream.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		retryDelays = old
	})
	return stream
}

const ms = time.Millisecond

func (p *Producer) failuresCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failures
}

func TestBackoffGrows(t *testing.T) {
	cam := &camera{}
	stream := testStream(t, cam, 0, 20*ms, 60*ms, 150*ms)
	require.NoError(t, stream.AddConsumer(newViewer()))

	// the dial always succeeds, but sessions give no media
	require.Eventually(t, func() bool { return cam.count() == 5 }, 2*time.Second, ms)

	cam.mu.Lock()
	defer cam.mu.Unlock()
	for i, delay := range []time.Duration{20 * ms, 60 * ms, 150 * ms, 150 * ms} {
		require.GreaterOrEqual(t, cam.dials[i+1].Sub(cam.dials[i]), delay, "dial %d", i+1)
	}
}

func TestBackoffNewConsumer(t *testing.T) {
	cam := &camera{}
	stream := testStream(t, cam, 0, time.Hour)
	require.NoError(t, stream.AddConsumer(newViewer()))

	time.Sleep(50 * ms)
	require.Equal(t, 1, cam.count())

	// each new viewer gets one try at once
	require.NoError(t, stream.AddConsumer(newViewer()))
	time.Sleep(50 * ms)
	require.Equal(t, 2, cam.count())
}

func TestBackoffDialError(t *testing.T) {
	cam := &camera{}
	stream := testStream(t, cam, 0, 20*ms, time.Hour)
	require.NoError(t, stream.AddConsumer(newViewer()))
	cam.set(0, errors.New("pair-verify timeout"))

	time.Sleep(100 * ms)
	require.Equal(t, 2, cam.count())

	cam.set(time.Second, nil)
	require.NoError(t, stream.AddConsumer(newViewer()))
	require.Eventually(t, func() bool { return cam.count() >= 3 }, time.Second, ms)
}

func TestBackoffStop(t *testing.T) {
	cam := &camera{}
	stream := testStream(t, cam, 0, 50*ms, time.Hour)
	first := newViewer()
	require.NoError(t, stream.AddConsumer(first))
	time.Sleep(30 * ms)

	// nobody is watching: no more dials
	stream.RemoveConsumer(first)
	time.Sleep(100 * ms)
	require.Equal(t, 1, cam.count())

	// failures survive the stop, but the first dial of a new consumer is immediate
	require.Equal(t, 1, stream.producers[0].failuresCount())
	require.NoError(t, stream.AddConsumer(newViewer()))
	require.Equal(t, 2, cam.count())
	time.Sleep(100 * ms)
	require.Equal(t, 2, cam.count())
	require.Equal(t, 2, stream.producers[0].failuresCount())
}

func TestBackoffMedia(t *testing.T) {
	p := &Producer{failures: 5}

	p.countMedia(&mediaConn{})
	require.Equal(t, 5, p.failures)
	p.countMedia(&mediaConn{media: 10 * time.Second})
	require.Equal(t, partialFailures, p.failures)
	p.countMedia(&mediaConn{media: stableMedia})
	require.Equal(t, 0, p.failures)

	// a stable session ended: reconnect at once
	require.False(t, p.backoff(&mediaConn{media: stableMedia}, 0))
	require.Nil(t, p.timer)
}

func TestNoBackoffForOtherProducers(t *testing.T) {
	cam := &camera{plain: true}
	stream := testStream(t, cam, 0, time.Hour)
	require.NoError(t, stream.AddConsumer(newViewer()))
	require.Eventually(t, func() bool { return cam.count() >= 10 }, time.Second, ms)
}

func TestLogURL(t *testing.T) {
	require.Equal(t, "homekit://192.0.2.1:1234", logURL("homekit://192.0.2.1:1234?client_private=x"))
	require.Equal(t, "rtsp://192.0.2.1/a?b", logURL("rtsp://192.0.2.1/a?b"))
}
