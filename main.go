package main
import (
	"bytes"
	"encoding/json"
	"fmt"
	"image/jpeg"
	"net/http"
	"strconv"
	"time"
	"sync"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"
	"golang.org/x/image/vp8"
)

type Broadcaster struct {
	mu        sync.RWMutex
	listeners map[chan *rtp.Packet]struct{}
}

func (b *Broadcaster) Submit(p *rtp.Packet) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.listeners {
		select {
		case ch <- p:
		default:
		}
	}
}
func (b *Broadcaster) Register() chan *rtp.Packet {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan *rtp.Packet, 100)
	b.listeners[ch] = struct{}{}
	return ch
}

func (b *Broadcaster) Unregister(ch chan *rtp.Packet) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.listeners, ch)
	close(ch)
}

var videoBroadcaster = &Broadcaster{
	listeners: make(map[chan *rtp.Packet]struct{}),
}

func signaling(w http.ResponseWriter, r *http.Request) {
	peerConnection, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:stun.l.google.com:19302"},
			},
		},
	})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	peerConnection.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if track.Kind() != webrtc.RTPCodecTypeVideo {
			return
		}

		go func() {
			ticker := time.NewTicker(3 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					_ = peerConnection.WriteRTCP([]rtcp.Packet{
						&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())},
					})
				case <-r.Context().Done():
					return
				}
			}
		}()

		for {
			rtpPacket, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			videoBroadcaster.Submit(rtpPacket)
		}
	})

	peerConnection.OnICEConnectionStateChange(func(connectionState webrtc.ICEConnectionState) {
		fmt.Printf("ICE Connection State has changed: %s\n", connectionState.String())
	})

	var offer webrtc.SessionDescription
	if err = json.NewDecoder(r.Body).Decode(&offer); err != nil {
		return;
		// panic(err)
	}

	if err = peerConnection.SetRemoteDescription(offer); err != nil {
		return;
		// panic(err)
	}

	answer, err := peerConnection.CreateAnswer(nil)
	if err != nil {
		return;
		// panic(err)
	}

	gatherComplete := webrtc.GatheringCompletePromise(peerConnection)

	if err = peerConnection.SetLocalDescription(answer); err != nil {
		return;
		// panic(err)
	}

	<-gatherComplete

	response, err := json.Marshal(*peerConnection.LocalDescription())
	if err != nil {
		return;
		// panic(err)
	}

	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(response); err != nil {
		return;
		// panic(err)
	}
}

func snapshot(w http.ResponseWriter, r *http.Request) {
	myChan := videoBroadcaster.Register()
	defer videoBroadcaster.Unregister(myChan)

	timeout := time.After(15 * time.Second)
	sampleBuilder := samplebuilder.New(20, &codecs.VP8Packet{}, 90000)
	decoder := vp8.NewDecoder()

	for {
		select {
		case <-timeout:
			http.Error(w, "Timeout: Tidak mendapat keyframe", http.StatusGatewayTimeout)
			return
		case <-r.Context().Done():
			return
		case p := <-myChan:
			sampleBuilder.Push(p)
			sample := sampleBuilder.Pop()
			if sample == nil {
				continue
			}

			if (sample.Data[0] & 0x1) != 0 {
				continue
			}

			decoder.Init(bytes.NewReader(sample.Data), len(sample.Data))
			if _, err := decoder.DecodeFrameHeader(); err != nil {
				continue
			}

			img, err := decoder.DecodeFrame()
			if err != nil {
				continue
			}

			buf := new(bytes.Buffer)
			if err := jpeg.Encode(buf, img, nil); err != nil {
				http.Error(w, "Encode error", 500)
				return
			}

			w.Header().Set("Content-Type", "image/jpeg")
			w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
			_, _ = w.Write(buf.Bytes())
			return
		}
	}
}

func main() {
    http.Handle("/", http.FileServer(http.Dir(".")))
    http.HandleFunc("/signal", signaling)
    http.HandleFunc("/snapshot", snapshot)

    port := ":8080"
    fmt.Printf("🚀 Server running on http://localhost%s\n", port)
    fmt.Println("Gunakan /signal untuk WebRTC dan /snapshot untuk ambil gambar.")

    if err := http.ListenAndServe(port, nil); err != nil {
        fmt.Printf("Server error: %v", err)
    }
}
