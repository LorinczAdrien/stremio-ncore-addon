package main

import (
	"log"
	"sync"
	"time"

	bittorrent "github.com/anacrolix/torrent"
)

// streamGate pauses the downloads of every torrent that isn't being streamed while anything is
// streaming, so on a slow connection the film being watched gets all the bandwidth. Uploading
// (seeding) is not affected. Only used with -download-all: without it, torrents nobody reads
// don't download anyway. A nil *streamGate does nothing.
type streamGate struct {
	client      *bittorrent.Client
	resumeDelay time.Duration

	mu          sync.Mutex
	streams     map[*bittorrent.Torrent]int // open streams per torrent
	paused      bool                        // background downloads are paused
	resumeTimer *time.Timer
}

func newStreamGate(client *bittorrent.Client, resumeDelay time.Duration) *streamGate {
	return &streamGate{
		client:      client,
		resumeDelay: resumeDelay,
		streams:     make(map[*bittorrent.Torrent]int),
	}
}

// begin marks t as being streamed and pauses the other torrents. Call end when the stream closes.
func (g *streamGate) begin(t *bittorrent.Torrent) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.resumeTimer != nil {
		g.resumeTimer.Stop()
		g.resumeTimer = nil
	}
	g.streams[t]++
	t.AllowDataDownload()
	if g.paused {
		return
	}
	g.paused = true
	paused := 0
	for _, other := range g.client.Torrents() {
		if g.streams[other] == 0 {
			other.DisallowDataDownload()
			paused++
		}
	}
	log.Printf("streaming %s: paused downloading of %d other torrents", t.Name(), paused)
}

// end marks one stream of t as closed. Once nothing has streamed for resumeDelay, background
// downloads resume. The delay matters: TVs close and reopen the connection when seeking.
func (g *streamGate) end(t *bittorrent.Torrent) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.streams[t]--
	if g.streams[t] > 0 {
		return
	}
	delete(g.streams, t)
	if len(g.streams) > 0 {
		// Something else is still streaming: t is a background download now
		t.DisallowDataDownload()
		return
	}
	g.resumeTimer = time.AfterFunc(g.resumeDelay, g.resume)
}

func (g *streamGate) resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.streams) > 0 || !g.paused {
		return
	}
	g.paused = false
	torrents := g.client.Torrents()
	for _, t := range torrents {
		t.AllowDataDownload()
	}
	log.Printf("nothing streamed for %s: resumed downloading of %d torrents", g.resumeDelay, len(torrents))
}

// added pauses a newly added torrent if something else is streaming right now.
func (g *streamGate) added(t *bittorrent.Torrent) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused && g.streams[t] == 0 {
		t.DisallowDataDownload()
	}
}
