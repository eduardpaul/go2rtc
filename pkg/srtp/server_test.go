package srtp

import (
	"net"
	"sync"
	"testing"
	"time"
)

// Closing a server while packets arrive must not crash its reader goroutine.
// The reader used to re-read s.conn on every loop: Close (and DelSession of the
// last session) set it to nil between two reads, and the next ReadFrom on the
// nil interface was a nil pointer dereference that took the whole process down
// (the HomeKit producer stops its SRTP servers whenever the doorbell stream stops).
func TestServerCloseWhileReceiving(t *testing.T) {
	packet := make([]byte, 64)
	packet[0], packet[1] = 0x80, 99 // RTP v2, video payload type: goes through the RTP branch

	for i := 0; i < 300; i++ {
		s := NewServer("127.0.0.1:0")
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		dst := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: s.Port()}
		src, err := net.DialUDP("udp", nil, dst)
		if err != nil {
			t.Fatal(err)
		}

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = src.Write(packet)
				}
			}
		}()

		time.Sleep(time.Millisecond)
		s.Close()
		close(stop)
		wg.Wait()
		_ = src.Close()
	}
	time.Sleep(10 * time.Millisecond) // let a crashing reader goroutine surface
}

// After the last session goes and the socket is closed, a new session must get a
// fresh socket served by a reader of its own (not one left over from the old socket).
func TestServerRestartAfterLastSession(t *testing.T) {
	s := NewServer("127.0.0.1:0")
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s.conn != nil {
		t.Fatal("Close left the socket set")
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.conn == nil || s.Port() == 0 {
		t.Fatal("Start after Close did not open a new socket")
	}
}
