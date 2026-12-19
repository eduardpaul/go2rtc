package mjpeg

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

// silentCamera connects and never sends a frame
type silentCamera struct {
	core.Connection
	stopped chan struct{}
}

func (c *silentCamera) Start() error {
	<-c.stopped
	return nil
}

func (c *silentCamera) Stop() error {
	close(c.stopped)
	return c.Connection.Stop()
}

func TestKeyframeClientGone(t *testing.T) {
	for _, dial := range []time.Duration{0, 200 * time.Millisecond} { // client leaves after and during the dial
		cam := &silentCamera{
			Connection: core.Connection{Medias: []*core.Media{{
				Kind:      core.KindVideo,
				Direction: core.DirectionRecvonly,
				Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
			}}},
			stopped: make(chan struct{}),
		}
		streams.HandleFunc("silent", func(string) (core.Producer, error) {
			time.Sleep(dial)
			return cam, nil
		})
		_, err := streams.New("silent_camera", "silent:")
		require.NoError(t, err)

		returned := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlerKeyframe(w, r)
			close(returned)
		}))

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/frame.jpeg?src=silent_camera", nil)
		_, err = http.DefaultClient.Do(req)
		require.Error(t, err)
		cancel()

		// the handler should not wait for a frame, and the camera should be released
		for _, ch := range []chan struct{}{returned, cam.stopped} {
			select {
			case <-ch:
			case <-time.After(2 * time.Second):
				require.FailNow(t, "stream is still open for the client that has left")
			}
		}

		srv.Close()
		streams.Delete("silent_camera")
	}
}
