package main

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	bittorrent "github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"
)

const (
	testFileSize  = 6 << 20
	testRateLimit = 1 << 20 // downloader speed in bytes per second, so progress can be watched
	testDelay     = 500 * time.Millisecond
)

func newTestClient(t *testing.T, dir string, limit rate.Limit) *bittorrent.Client {
	t.Helper()
	cfg := bittorrent.NewDefaultClientConfig()
	cfg.DataDir = dir
	cfg.ListenPort = 0
	cfg.NoDHT = true
	cfg.DisablePEX = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true
	if limit > 0 {
		cfg.DownloadRateLimiter = rate.NewLimiter(limit, 256<<10)
	}
	client, err := bittorrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// newTestTorrent writes a file of random data into dir and returns a torrent for it.
func newTestTorrent(t *testing.T, dir, name string) *metainfo.MetaInfo {
	t.Helper()
	data := make([]byte, testFileSize)
	rand.Read(data)
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file, data, 0o644); err != nil {
		t.Fatal(err)
	}
	info := metainfo.Info{PieceLength: 256 << 10}
	if err := info.BuildFromFilePath(file); err != nil {
		t.Fatal(err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	return &metainfo.MetaInfo{InfoBytes: infoBytes}
}

// swarm seeds the given torrents from one client and adds them to a speed-limited downloader,
// the same way the server does with -download-all.
func swarm(t *testing.T, names ...string) (*bittorrent.Client, *bittorrent.Client, []*metainfo.MetaInfo) {
	seedDir := t.TempDir()
	seeder := newTestClient(t, seedDir, 0)
	downloader := newTestClient(t, t.TempDir(), testRateLimit)
	var infos []*metainfo.MetaInfo
	for _, name := range names {
		mi := newTestTorrent(t, seedDir, name)
		st, err := seeder.AddTorrent(mi)
		if err != nil {
			t.Fatal(err)
		}
		<-st.GotInfo()
		st.VerifyData()
		if st.BytesMissing() != 0 {
			t.Fatalf("seeder is missing data of %s", name)
		}
		infos = append(infos, mi)
	}
	return seeder, downloader, infos
}

func add(t *testing.T, downloader, seeder *bittorrent.Client, mi *metainfo.MetaInfo) *bittorrent.Torrent {
	t.Helper()
	tor, err := downloader.AddTorrent(mi)
	if err != nil {
		t.Fatal(err)
	}
	<-tor.GotInfo()
	tor.DownloadAll()
	tor.AddClientPeer(seeder)
	return tor
}

// progress returns how many bytes each torrent downloads during d.
func progress(d time.Duration, torrents ...*bittorrent.Torrent) []int64 {
	before := make([]int64, len(torrents))
	for i, tor := range torrents {
		before[i] = tor.BytesCompleted()
	}
	time.Sleep(d)
	grown := make([]int64, len(torrents))
	for i, tor := range torrents {
		grown[i] = tor.BytesCompleted() - before[i]
	}
	return grown
}

func waitComplete(t *testing.T, tor *bittorrent.Torrent, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for tor.BytesMissing() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not finish: %d of %d bytes", tor.Name(), tor.BytesCompleted(), tor.Length())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestStreamGate(t *testing.T) {
	seeder, downloader, infos := swarm(t, "watched", "background", "added-later")
	watched := add(t, downloader, seeder, infos[0])
	background := add(t, downloader, seeder, infos[1])
	gate := newStreamGate(downloader, testDelay)

	// Streaming one torrent pauses the other; chunks already requested may still arrive
	gate.begin(watched)
	time.Sleep(500 * time.Millisecond)
	grown := progress(2*time.Second, watched, background)
	if grown[0] < 512<<10 {
		t.Fatalf("watched torrent barely downloaded while streaming: %d bytes", grown[0])
	}
	if grown[1] > 0 {
		t.Fatalf("background torrent kept downloading while something streamed: %d bytes", grown[1])
	}

	// A torrent added during the stream starts paused
	addedLater := add(t, downloader, seeder, infos[2])
	gate.added(addedLater)
	time.Sleep(500 * time.Millisecond)
	if grown := progress(time.Second, addedLater); grown[0] > 0 {
		t.Fatalf("torrent added during a stream downloaded %d bytes", grown[0])
	}

	// Reconnecting within the delay (a TV seeking) does not resume the others
	gate.end(watched)
	gate.begin(watched)
	time.Sleep(2 * testDelay)
	if grown := progress(time.Second, background); grown[0] > 0 {
		t.Fatalf("background torrent resumed while the stream was only reopened: %d bytes", grown[0])
	}

	// After the last stream ends and the delay passes, everything completes
	gate.end(watched)
	for _, tor := range []*bittorrent.Torrent{watched, background, addedLater} {
		waitComplete(t, tor, 30*time.Second)
	}
}

func TestStreamGateNil(t *testing.T) {
	// Without -download-all there is no gate, and the handlers call it anyway
	var gate *streamGate
	gate.begin(nil)
	gate.added(nil)
	gate.end(nil)
}
