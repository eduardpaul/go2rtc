package homekit

import (
	"bufio"
	"encoding/hex"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// fakeCamera is a HomeKit camera on the loopback. It supports everything up to the
// stream start, and sends only those media that the test asks for.
type fakeCamera struct {
	proxyServer
	url  string
	acc  *hap.Accessory
	srtp *srtp.Server

	consumer *Consumer
	started  chan *Consumer
	events   chan string // stream commands and conn close, in order

	hangOnAccessories bool
	hangOnSetup       bool
	hang              chan struct{}
}

func newFakeCamera(t *testing.T) *fakeCamera {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	f := &fakeCamera{
		acc:     camera.NewAccessory("test", "test", "test", "-", "1"),
		srtp:    srtp.NewServer("127.0.0.1:0"),
		started: make(chan *Consumer, 1),
		events:  make(chan string, 10),
		hang:    make(chan struct{}),
	}
	require.NoError(t, f.srtp.Start())

	query := url.Values{
		"client_id":      {hap.GenerateUUID()},
		"client_private": {hex.EncodeToString(hap.GenerateKey())},
	}
	f.url = "homekit://" + ln.Addr().String() + "?" + query.Encode()

	t.Cleanup(func() {
		close(f.hang)
		_ = ln.Close()
		f.srtp.Close()
	})

	server := &hap.Server{DeviceID: "AA:BB:CC:DD:EE:FF", DevicePrivate: hap.GenerateKey()}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
				req, err := http.ReadRequest(rw.Reader)
				if err != nil {
					return
				}
				_, key, err := server.PairVerify(req, rw)
				if err != nil {
					return
				}
				secure, err := hap.NewConn(conn, rw, key, false)
				if err != nil {
					return
				}
				_ = ServerHandler(f)(secure)
				f.events <- "conn closed"
			}()
		}
	}()

	return f
}

func (f *fakeCamera) GetAccessories(net.Conn) []*hap.Accessory {
	if f.hangOnAccessories {
		<-f.hang
	}
	return []*hap.Accessory{f.acc}
}

func (f *fakeCamera) GetCharacteristic(_ net.Conn, _ uint8, iid uint64) any {
	char := f.acc.GetCharacterByID(iid)
	if char.Type == camera.TypeSetupEndpoints {
		s, _ := tlv8.MarshalBase64(f.consumer.GetAnswer())
		return s
	}
	return char.Value
}

func (f *fakeCamera) SetCharacteristic(conn net.Conn, _ uint8, iid uint64, value any) {
	switch f.acc.GetCharacterByID(iid).Type {
	case camera.TypeSetupEndpoints:
		if f.hangOnSetup {
			<-f.hang
		}
		var offer camera.SetupEndpointsRequest
		_ = tlv8.UnmarshalBase64(value, &offer)
		f.consumer = NewConsumer(conn, f.srtp)
		f.consumer.SetOffer(&offer)

	case camera.TypeSelectedStreamConfiguration:
		var control struct {
			Control camera.SessionControl `tlv8:"1"`
		}
		_ = tlv8.UnmarshalBase64(value, &control)
		switch {
		case control.Control.SessionID != f.consumer.SessionID():
			f.events <- "wrong session"
		case control.Control.Command == camera.SessionCommandStart:
			var conf camera.SelectedStreamConfiguration
			_ = tlv8.UnmarshalBase64(value, &conf)
			f.consumer.SetConfig(&conf)
			f.events <- "start"
			f.started <- f.consumer
		case control.Control.Command == camera.SessionCommandEnd:
			f.events <- "end"
		}
	}
}

func (f *fakeCamera) GetImage(net.Conn, int, int) []byte { return nil }

// send sends packets to the session until the test ends
func send(t *testing.T, session *srtp.Session, interval time.Duration) (stop func()) {
	done := make(chan struct{})
	var stopped atomic.Bool
	stop = func() {
		if stopped.CompareAndSwap(false, true) {
			close(done)
		}
	}
	t.Cleanup(stop)
	go func() {
		for seq := uint16(1); ; seq++ {
			select {
			case <-done:
				return
			case <-time.After(interval):
				_, _ = session.WriteRTP(&rtp.Packet{
					Header:  rtp.Header{SequenceNumber: seq, Timestamp: uint32(seq) * 480},
					Payload: []byte{0x65, 1, 2, 3},
				})
			}
		}
	}()
	return
}

func (f *fakeCamera) event(t *testing.T, timeout time.Duration) string {
	select {
	case s := <-f.events:
		return s
	case <-time.After(timeout):
		require.FailNow(t, "no event from camera")
		return ""
	}
}

func dialFake(t *testing.T, f *fakeCamera) *Client {
	client, err := Dial(f.url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Stop() })
	return client
}

// addTrack adds a consumer for the kind and returns its packets counter
func addTrack(t *testing.T, client *Client, kind string) *atomic.Int32 {
	for _, media := range client.GetMedias() {
		if media.Kind != kind || media.Direction != core.DirectionRecvonly {
			continue
		}
		track, err := client.GetTrack(media, media.Codecs[0])
		require.NoError(t, err)

		count := new(atomic.Int32)
		sender := core.NewSender(media, track.Codec)
		sender.Handler = func(*rtp.Packet) { count.Add(1) }
		sender.HandleRTP(track)
		return count
	}
	require.FailNow(t, "no media "+kind)
	return nil
}

func start(client *Client) (chan error, time.Time) {
	ch := make(chan error, 1)
	go func() { ch <- client.Start() }()
	return ch, time.Now()
}

func wait(t *testing.T, ch chan error, timeout time.Duration) error {
	select {
	case err := <-ch:
		return err
	case <-time.After(timeout):
		require.FailNow(t, "Start didn't return")
		return nil
	}
}

// requireReleased checks that UDP ports of the client are free
func requireReleased(t *testing.T, client *Client) {
	for _, session := range []*srtp.Session{client.videoSession, client.audioSession} {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: int(session.Local.Port)})
		require.NoError(t, err)
		_ = conn.Close()
	}
}

func TestProducerNoVideo(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	client := dialFake(t, cam)
	addTrack(t, client, core.KindVideo)

	ch, ts := start(client)
	require.Equal(t, "start", cam.event(t, time.Second))
	require.NoError(t, wait(t, ch, core.ConnDeadline+time.Second))
	require.GreaterOrEqual(t, time.Since(ts), core.ConnDeadline)

	// everything is closed before the reconnect
	require.Equal(t, "end", cam.event(t, time.Second))
	require.Equal(t, "conn closed", cam.event(t, time.Second))
	requireReleased(t, client)
	require.Zero(t, client.MediaTime())

	// the tracks are still open for moving to the next session
	require.Len(t, client.Receivers[0].Senders(), 1)
}

func TestProducerStop(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	client := dialFake(t, cam)
	video := addTrack(t, client, core.KindVideo)

	ch, _ := start(client)
	require.Equal(t, "start", cam.event(t, time.Second))
	send(t, (<-cam.started).videoSession, 20*time.Millisecond)
	require.Eventually(t, func() bool { return video.Load() > 10 }, 2*time.Second, 10*time.Millisecond)
	require.NotZero(t, client.MediaTime())

	require.NoError(t, ignoreClosed(client.Stop()))
	require.Equal(t, "end", cam.event(t, time.Second))
	require.Equal(t, "conn closed", cam.event(t, time.Second))
	requireReleased(t, client)
	require.NoError(t, wait(t, ch, core.ConnDeadline+time.Second))
}

// HAP conn can be closed twice: by the session end and by the Connection
func ignoreClosed(err error) error {
	if err != nil && strings.Contains(err.Error(), net.ErrClosed.Error()) {
		return nil
	}
	return err
}

func TestProducerStopDuringSetup(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	cam.hangOnSetup = true
	client := dialFake(t, cam)
	addTrack(t, client, core.KindVideo)

	ch, _ := start(client)
	time.Sleep(200 * time.Millisecond)
	ts := time.Now()
	_ = client.Stop()
	require.Less(t, time.Since(ts), endDeadline)
	require.Error(t, wait(t, ch, time.Second))
	requireReleased(t, client)
}

func TestProducerSetupTimeout(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	cam.hangOnSetup = true
	client := dialFake(t, cam)
	addTrack(t, client, core.KindVideo)

	ch, _ := start(client)
	require.Error(t, wait(t, ch, setupDeadline+time.Second))
	requireReleased(t, client)
}

func TestProducerDialTimeout(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	cam.hangOnAccessories = true

	ts := time.Now()
	_, err := Dial(cam.url, nil)
	require.Error(t, err)
	require.Less(t, time.Since(ts), core.ConnDeadline+time.Second)
}

func TestProducerAudioWithoutVideo(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	client := dialFake(t, cam)
	addTrack(t, client, core.KindVideo)
	audio := addTrack(t, client, core.KindAudio)

	ch, ts := start(client)
	send(t, (<-cam.started).audioSession, 30*time.Millisecond)

	// audio isn't cut after the first seconds, but it can't replace video forever
	require.NoError(t, wait(t, ch, audioOnlyDeadline+core.ConnDeadline+time.Second))
	require.Greater(t, time.Since(ts), audioOnlyDeadline)
	require.Greater(t, audio.Load(), int32(100))
	require.Greater(t, client.MediaTime(), audioOnlyDeadline/2)
}

func TestProducerVideoLost(t *testing.T) {
	t.Parallel()
	cam := newFakeCamera(t)
	client := dialFake(t, cam)
	video := addTrack(t, client, core.KindVideo)
	addTrack(t, client, core.KindAudio)

	ch, _ := start(client)
	consumer := <-cam.started
	send(t, consumer.audioSession, 30*time.Millisecond)
	stop := send(t, consumer.videoSession, 20*time.Millisecond)
	require.Eventually(t, func() bool { return video.Load() > 10 }, 2*time.Second, 10*time.Millisecond)

	// as before: video that was there and stopped ends the session, despite the audio
	stop()
	ts := time.Now()
	require.NoError(t, wait(t, ch, core.ConnDeadline+time.Second))
	require.Greater(t, time.Since(ts), core.ConnDeadline-time.Second)
}

func TestProducerLateTracks(t *testing.T) {
	for _, kinds := range [][2]string{
		{core.KindVideo, core.KindAudio}, // ex. snapshot, then a talk
		{core.KindAudio, core.KindVideo}, // ex. talk, then a snapshot
	} {
		t.Run(kinds[0]+" first", func(t *testing.T) {
			t.Parallel()
			cam := newFakeCamera(t)
			client := dialFake(t, cam)
			first := addTrack(t, client, kinds[0])

			start(client)
			consumer := <-cam.started
			send(t, consumer.videoSession, 20*time.Millisecond)
			send(t, consumer.audioSession, 30*time.Millisecond)
			require.Eventually(t, func() bool { return first.Load() > 0 }, 2*time.Second, 10*time.Millisecond)

			second := addTrack(t, client, kinds[1])
			require.Eventually(t, func() bool { return second.Load() > 0 }, 2*time.Second, 10*time.Millisecond)
		})
	}
}
