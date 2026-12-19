package homekit

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

const (
	// setupDeadline limits all HAP requests for starting the stream
	setupDeadline = 2 * core.ConnDeadline
	// endDeadline limits the request for ending the stream, because Stop
	// is called under the stream lock and the camera may not answer anymore
	endDeadline = time.Second
	// audioOnlyDeadline - how long audio alone keeps the session which should
	// have video, but the camera hasn't sent any. Somebody may be talking.
	audioOnlyDeadline = 4 * core.ConnDeadline
)

// Deprecated: rename to Producer
type Client struct {
	core.Connection

	hap  *hap.Client
	srtp *srtp.Server

	videoSRTP *srtp.Server
	audioSRTP *srtp.Server

	videoConfig camera.SupportedVideoStreamConfiguration
	audioConfig camera.SupportedAudioStreamConfiguration

	videoSession *srtp.Session
	audioSession *srtp.Session

	// audioSend/audioSeq give the backchannel SSRC a strictly increasing RTP
	// timestamp/sequence across AddTrack calls (one per talkback route). They
	// must never reset, or the camera treats the stream as stale. audioMu
	// guards them because overlapping routes call AddTrack concurrently.
	audioMu   sync.Mutex
	audioSend uint32
	audioSeq  uint16

	// tracks can be added after Start, so they are looked up for each packet
	videoTrack atomic.Pointer[core.Receiver]
	audioTrack atomic.Pointer[core.Receiver]

	firstMedia atomic.Int64 // time of the first and the last media packets
	lastMedia  atomic.Int64

	streamMu sync.Mutex // protects stream, SRTP servers and closed
	stream   *camera.Stream
	closed   bool

	MaxWidth  int `json:"-"`
	MaxHeight int `json:"-"`
	Bitrate   int `json:"-"` // in bits/s
}

func Dial(rawURL string, server *srtp.Server) (*Client, error) {
	conn, err := hap.Dial(rawURL)
	if err != nil {
		return nil, err
	}

	client := &Client{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "homekit",
			Protocol:   "udp",
			RemoteAddr: conn.Conn.RemoteAddr().String(),
			Source:     rawURL,
			Transport:  conn,
		},
		hap:  conn,
		srtp: server,
	}

	// device can pass pair-verify and not answer after that, it's a dial error:
	// a producer without medias will leave its consumers without tracks
	if err = client.readMedias(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return client, nil
}

func (c *Client) Conn() net.Conn {
	return c.hap.Conn
}

func (c *Client) readMedias() error {
	// called under the stream lock, so don't wait forever for an answer
	_ = c.hap.Conn.SetDeadline(time.Now().Add(core.ConnDeadline))
	acc, err := c.hap.GetFirstAccessory()
	_ = c.hap.Conn.SetDeadline(time.Time{})
	if err != nil {
		return err
	}

	char := acc.GetCharacter(camera.TypeSupportedVideoStreamConfiguration)
	if char == nil {
		return errors.New("homekit: accessory without video config")
	}
	if err = char.ReadTLV8(&c.videoConfig); err != nil {
		return err
	}

	char = acc.GetCharacter(camera.TypeSupportedAudioStreamConfiguration)
	if char == nil {
		return errors.New("homekit: accessory without audio config")
	}
	if err = char.ReadTLV8(&c.audioConfig); err != nil {
		return err
	}

	c.SDP = fmt.Sprintf("%+v\n%+v", c.videoConfig, c.audioConfig)

	c.Medias = []*core.Media{
		videoToMedia(c.videoConfig.Codecs),
		audioToMedia(c.audioConfig.Codecs),
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{
				{
					Name:        core.CodecJPEG,
					ClockRate:   90000,
					PayloadType: core.PayloadTypeRAW,
				},
			},
		},
	}

	// PR #1981: advertise a single clean AAC-ELD sendonly speaker codec.
	// A messy list (all recv codecs + a plain AAC) makes RTSP MatchMedia pick
	// the wrong codec/config for the ffmpeg talkback producer.
	c.Medias = append(c.Medias, &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{
			{
				Name:      core.CodecELD,
				ClockRate: 16000,
				Channels:  1,
			},
		},
	})

	return nil
}

func (c *Client) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	track, err := c.Connection.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}

	switch {
	case codec.Name == core.CodecJPEG: // snapshots, not from the stream
	case codec.Kind() == core.KindVideo:
		c.videoTrack.Store(track)
	case codec.Kind() == core.KindAudio:
		c.audioTrack.Store(track)
	}

	return track, nil
}

// MediaTime returns how long the session was giving media. A session can start
// without errors and give nothing (ex. the camera is a battery or a wireless unit
// behind a hub and the hub has lost it).
func (c *Client) MediaTime() time.Duration {
	return time.Duration(c.lastMedia.Load() - c.firstMedia.Load())
}

func (c *Client) onMedia() {
	now := time.Now().UnixNano()
	c.firstMedia.CompareAndSwap(0, now)
	c.lastMedia.Store(now)
}

func (c *Client) Start() error {
	// leave nothing open on the camera, whatever the reason for the exit
	defer c.close()

	if c.Receivers == nil {
		return errors.New("producer without tracks")
	}

	if c.Receivers[0].Codec.Name == core.CodecJPEG {
		return c.startMJPEG()
	}

	videoCodec := trackToVideo(c.videoTrack.Load(), &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	audioCodec := trackToAudio(c.audioTrack.Load(), &c.audioConfig.Codecs[0])

	if err := c.startSRTP(); err != nil {
		return err
	}

	// without a deadline a hung camera will block the producer forever
	_ = c.hap.Conn.SetDeadline(time.Now().Add(setupDeadline))
	stream, err := camera.NewStream(c.hap, videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate)
	if err != nil {
		return err
	}
	_ = c.hap.Conn.SetDeadline(time.Time{})

	c.videoSession.PayloadType = 99
	c.videoSession.RTCPInterval = 500 * time.Millisecond
	c.audioSession.PayloadType = 110
	c.audioSession.RTCPInterval = 5 * time.Second

	start := time.Now()
	deadline := time.NewTimer(core.ConnDeadline)

	var hasVideo atomic.Bool

	c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
		track := c.videoTrack.Load()
		if track == nil {
			return
		}
		hasVideo.Store(true)
		deadline.Reset(core.ConnDeadline)
		c.onMedia()
		track.WriteRTP(packet)
		c.Recv += len(packet.Payload)
	}

	c.audioSession.OnReadRTP = timekeeper(func(packet *rtp.Packet) {
		track := c.audioTrack.Load()
		if track == nil {
			return
		}
		// video (if somebody wants it) is what keeps the session, but while
		// the camera hasn't sent any, audio is better than nothing for a while
		if c.videoTrack.Load() == nil || (!hasVideo.Load() && time.Since(start) < audioOnlyDeadline) {
			deadline.Reset(core.ConnDeadline)
		}
		c.onMedia()
		track.WriteRTP(packet)
		c.Recv += len(packet.Payload)
	})

	c.streamMu.Lock()
	if c.closed {
		c.streamMu.Unlock()
		return nil
	}
	c.stream = stream
	c.videoSRTP.AddSession(c.videoSession)
	c.audioSRTP.AddSession(c.audioSession)
	c.streamMu.Unlock()

	<-deadline.C

	return nil
}

func (c *Client) Stop() error {
	c.close()
	return c.Connection.Stop()
}

func (c *Client) startSRTP() error {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()

	if c.closed {
		return net.ErrClosed
	}

	c.videoSRTP = srtp.NewServer(":0")
	if err := c.videoSRTP.Start(); err != nil {
		return err
	}
	c.audioSRTP = srtp.NewServer(":0")
	if err := c.audioSRTP.Start(); err != nil {
		return err
	}

	c.videoSession = &srtp.Session{Local: c.srtpEndpoint(c.videoSRTP)}
	c.audioSession = &srtp.Session{Local: c.srtpEndpoint(c.audioSRTP)}
	return nil
}

// close ends the stream on the camera, then closes the SRTP sockets and the HAP
// conn. Tracks stay open, so a reconnect can move consumers to a new session.
func (c *Client) close() {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()

	if c.closed {
		return
	}
	c.closed = true

	if c.stream != nil {
		_ = c.hap.Conn.SetDeadline(time.Now().Add(endDeadline))
		_ = c.stream.Close()
	}

	// requests in progress (stream setup, snapshot) will fail
	_ = c.hap.Close()

	if c.videoSRTP != nil {
		c.videoSRTP.Close()
	}
	if c.audioSRTP != nil {
		c.audioSRTP.Close()
	}
}

func (c *Client) startMJPEG() error {
	receiver := c.Receivers[0]

	for {
		b, err := c.hap.GetImage(1920, 1080)
		if err != nil {
			return err
		}

		c.onMedia()
		c.Recv += len(b)

		packet := &rtp.Packet{
			Header:  rtp.Header{Timestamp: core.Now90000()},
			Payload: b,
		}
		receiver.WriteRTP(packet)
	}
}

func (c *Client) srtpEndpoint(server *srtp.Server) *srtp.Endpoint {
	return &srtp.Endpoint{
		Addr:       c.hap.LocalIP(),
		Port:       uint16(server.Port()),
		MasterKey:  []byte(core.RandString(16, 0)),
		MasterSalt: []byte(core.RandString(14, 0)),
		SSRC:       rand.Uint32(),
	}
}

func timekeeper(handler core.HandlerFunc) core.HandlerFunc {
	const sampleRate = 16000
	const sampleSize = 480

	var send time.Duration
	var firstTime time.Time

	return func(packet *rtp.Packet) {
		now := time.Now()

		if send != 0 {
			elapsed := now.Sub(firstTime) * sampleRate / time.Second
			if send+sampleSize > elapsed {
				return // drop overflow frame
			}
		} else {
			firstTime = now
		}

		send += sampleSize

		packet.Timestamp = uint32(send)

		handler(packet)
	}
}

// AddTrack sends backchannel (talkback) audio to the camera.
//
// HomeKit doorbells such as the Aqara G4 only play AAC-ELD framed exactly like
// their own microphone stream: one AU per RTP packet wrapped in an RFC 3640
// AU-header, timestamp +480 per AU (30 ms @ 16 kHz, matching the advertised
// RTPTime=30), real-time cadence, and the marker bit on the first packet.
func (c *Client) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	if codec.Name != core.CodecELD {
		return nil // GetMedias only advertises an AAC-ELD sendonly track
	}

	const sampleSize = 480 // libfdk_aac ELD with -frame_length 480

	// Send pacing: spaces AUs that arrive bunched (e.g. ALSA capture periods)
	// so the doorbell's jitter buffer gets a steady flow. Non-accumulating:
	// it never builds standing latency after an idle gap.
	pace := 30 * time.Millisecond
	if v := os.Getenv("TALKBACK_PACE_MS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			pace = time.Duration(n) * time.Millisecond
		}
	}

	c.audioMu.Lock()
	if c.audioSeq == 0 && c.audioSend == 0 {
		c.audioSeq = uint16(rand.Uint32())
		c.audioSend = rand.Uint32()
	}
	c.audioMu.Unlock()

	var nextSend time.Time
	var started bool

	writeAU := func(packet *rtp.Packet) {
		if c.audioSession == nil || c.audioSession.Remote == nil {
			return
		}

		if pace > 0 {
			now := time.Now()
			if now.Before(nextSend) {
				time.Sleep(nextSend.Sub(now))
				now = nextSend
			}
			nextSend = now.Add(pace)
		}

		// single-AU MPEG4-GENERIC payload: [AU-headers-length=16][AU-size<<3][AU]
		payload := make([]byte, 4+len(packet.Payload))
		payload[1] = 16
		binary.BigEndian.PutUint16(payload[2:], uint16(len(packet.Payload))<<3)
		copy(payload[4:], packet.Payload)

		c.audioMu.Lock()
		out := &rtp.Packet{
			Header: rtp.Header{
				Marker:         !started, // talkspurt start (RFC 3550 §5.1)
				SequenceNumber: c.audioSeq,
				Timestamp:      c.audioSend,
			},
			Payload: payload,
		}
		c.audioSeq++
		c.audioSend += sampleSize
		c.audioMu.Unlock()
		started = true

		if n, err := c.audioSession.WriteRTP(out); err == nil {
			c.Send += n
		}
	}

	sender := core.NewSender(media, track.Codec)
	if track.Codec.IsRTP() {
		// sources (ffmpeg RTSP/RTP) may bundle several AUs per packet
		sender.Handler = aac.RTPDepay(writeAU)
	} else {
		sender.Handler = writeAU
	}
	sender.HandleRTP(track)
	c.Senders = append(c.Senders, sender)

	return nil
}
