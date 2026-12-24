package main

import (
	"log"
	"sync"
	"time"

	bittorrent "github.com/anacrolix/torrent"
)

const (
	// How often connected peers are sampled and the peer count is checked
	peerKeeperInterval = 5 * time.Second
	// Below this many connected peers, remembered peers are handed back to the torrent for dialing
	minActivePeers = 8
	// Don't re-add remembered peers more often than this
	peerReaddInterval = 30 * time.Second
)

var peerKeepers sync.Map

// keepPeers remembers the address of every peer the torrent connects to and re-adds them when the
// number of connected peers drops. The client forgets a peer once its connection closes, and private
// trackers (no DHT or PEX) only hand out new peers on the next announce, up to 30 minutes later.
// Without this, a torrent can run out of peers and stop downloading until then.
func keepPeers(t *bittorrent.Torrent) {
	if _, loaded := peerKeepers.LoadOrStore(t.InfoHash(), struct{}{}); loaded {
		return
	}
	go func() {
		defer peerKeepers.Delete(t.InfoHash())
		known := make(map[string]bittorrent.PeerInfo)
		var lastReadd time.Time
		ticker := time.NewTicker(peerKeeperInterval)
		defer ticker.Stop()
		for {
			select {
			case <-t.Closed():
				return
			case <-ticker.C:
			}
			connected := make(map[string]bool)
			for _, conn := range t.PeerConns() {
				if conn.RemoteAddr == nil {
					continue
				}
				addr := conn.RemoteAddr.String()
				connected[addr] = true
				known[addr] = bittorrent.PeerInfo{
					Addr:   conn.RemoteAddr,
					Source: conn.Discovery,
				}
			}
			if len(connected) >= minActivePeers || time.Since(lastReadd) < peerReaddInterval {
				continue
			}
			// Only the remembered peers we're not connected to right now
			peers := make([]bittorrent.PeerInfo, 0, len(known))
			for addr, peer := range known {
				if !connected[addr] {
					peers = append(peers, peer)
				}
			}
			if len(peers) == 0 {
				continue
			}
			added := t.AddPeers(peers)
			lastReadd = time.Now()
			log.Printf("%s: %d connected peers, re-added %d of %d disconnected remembered peers",
				t.Name(), len(connected), added, len(peers))
		}
	}()
}
