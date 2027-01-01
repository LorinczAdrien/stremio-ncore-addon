package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	bittorrent "github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/types/infohash"
	rangeparser "github.com/detarkende/stremio-ncore-addon/torrent-server/internal/range-parser"
	responses "github.com/detarkende/stremio-ncore-addon/torrent-server/internal/responses"
	gin "github.com/gin-gonic/gin"
	"golang.org/x/time/rate"
)

type AddTorrentRequest struct {
	Path string `json:"path"`
}

// contextReader stops waiting for torrent data once the request's context is cancelled
// (client disconnected), so the handler returns and the torrent reader gets closed.
type contextReader struct {
	ctx    context.Context
	reader bittorrent.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	return r.reader.ReadContext(r.ctx, b)
}

// streamResponse sends the headers right away (before any torrent data is available), so the
// client gets a response immediately and a disconnect is noticed while waiting for data.
func streamResponse(c *gin.Context, status int, length int64, contentType string, reader io.Reader) {
	c.Header("Content-Length", strconv.FormatInt(length, 10))
	c.Header("Content-Type", contentType)
	c.Status(status)
	c.Writer.WriteHeaderNow()
	c.Writer.Flush()
	io.Copy(c.Writer, reader)
}

func main() {
	var port int
	var downloadDir string
	var downloadAll bool
	var downloadLimit int
	var noDHT bool
	var noPEX bool
	var keepPeersEnabled bool
	var resumeDelay time.Duration

	flag.IntVar(&port, "p", 0, "Port to run the server on")
	flag.StringVar(&downloadDir, "d", "", "Directory to store downloads")
	flag.BoolVar(&downloadAll, "download-all", false, "Download added torrents completely, not just the parts being read")
	flag.IntVar(&downloadLimit, "download-limit", 0, "Download rate limit in bytes per second (0 = unlimited)")
	flag.BoolVar(&noDHT, "no-dht", false, "Disable DHT")
	flag.BoolVar(&noPEX, "no-pex", false, "Disable peer exchange")
	flag.BoolVar(&keepPeersEnabled, "keep-peers", true, "Remember peers and reconnect to them when the peer count drops")
	flag.DurationVar(&resumeDelay, "stream-resume-delay", 3*time.Minute, "With -download-all: resume background downloads this long after the last stream ends")

	flag.Parse()

	if port == 0 {
		log.Fatal("Port flag is required")
		return
	}
	if downloadDir == "" {
		log.Fatal("Download directory flag is required")
		return
	}

	fmt.Printf("Starting server on port %d. Downloading to directory: %s\n", port, downloadDir)

	cfg := bittorrent.NewDefaultClientConfig()
	cfg.DataDir = downloadDir // Store all downloads in a specific directory
	cfg.Seed = true
	cfg.NoDHT = noDHT
	cfg.DisablePEX = noPEX
	if downloadLimit > 0 {
		// The burst must hold at least one chunk (16 KiB), or reads block forever
		cfg.DownloadRateLimiter = rate.NewLimiter(rate.Limit(downloadLimit), max(downloadLimit, 256<<10))
	}

	client, err := bittorrent.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// With -download-all, pause background downloads while something is streaming
	var gate *streamGate
	if downloadAll {
		gate = newStreamGate(client, resumeDelay)
	}

	// No per-request logging: the output is forwarded to the addon's log
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	// Human-readable client status: peers, trackers and piece state per torrent
	r.GET("/status", func(c *gin.Context) {
		c.Header("Content-Type", "text/plain; charset=utf-8")
		client.WriteStatus(c.Writer)
	})

	r.GET("/torrents", func(c *gin.Context) {
		torrents := client.Torrents()
		response := responses.TorrentsToResponse(torrents)
		c.JSON(http.StatusOK, response)
	})

	r.POST("/torrents", func(c *gin.Context) {
		var json AddTorrentRequest
		if err := c.ShouldBindBodyWithJSON(&json); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		torrent, err := client.AddTorrentFromFile(json.Path)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		<-torrent.GotInfo()
		torrent.VerifyData()
		if downloadAll {
			torrent.DownloadAll()
			gate.added(torrent)
		}
		if keepPeersEnabled {
			keepPeers(torrent)
		}
		response := responses.TorrentToResponse(torrent)
		c.JSON(http.StatusOK, response)
	})

	r.GET("/torrents/:infoHash", func(c *gin.Context) {
		infoHash := c.Param("infoHash")
		torrent, ok := client.Torrent(infohash.FromHexString(infoHash))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "Torrent not found"})
			return
		}
		response := responses.TorrentToResponse(torrent)
		c.JSON(http.StatusOK, response)
	})

	r.DELETE("/torrents/:infoHash", func(c *gin.Context) {
		infoHash := c.Param("infoHash")
		torrent, ok := client.Torrent(infohash.FromHexString(infoHash))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "Torrent not found"})
			return
		}
		// Get torrent's root directory/files before dropping
		downloadPath := cfg.DataDir
		torrentName := torrent.Name()

		torrent.Drop()

		// Remove the data files
		fullPath := path.Join(downloadPath, torrentName)
		err := os.RemoveAll(fullPath)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"error":   "Torrent removed but failed to delete data files",
				"details": err.Error(),
			})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"message":  "Torrent and data deleted successfully",
			"infoHash": infoHash,
		})
	})

	r.Match([]string{"GET", "HEAD"}, "/torrents/:infoHash/files/*filePath", func(c *gin.Context) {
		infoHash := c.Param("infoHash")
		filepath := strings.TrimPrefix(c.Param("filePath"), "/")
		torrent, ok := client.Torrent(infohash.FromHexString(infoHash))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "Torrent not found"})
			return
		}

		<-torrent.GotInfo()
		var targetFile *bittorrent.File
		for _, file := range torrent.Files() {
			if file.Path() == filepath {
				targetFile = file
				break
			}
		}
		if targetFile == nil {
			println(filepath)
			c.JSON(http.StatusNotFound, gin.H{"error": "File not found: " + filepath})
			return
		}

		if c.Request.Method == "HEAD" {
			c.Status(http.StatusOK)
			c.Header("Content-Length", strconv.Itoa(int(targetFile.Length())))
			c.Header("Content-Type", getContentType(targetFile.Path()))
			c.Header("Accept-Ranges", "bytes")
			return
		}

		gate.begin(torrent)
		defer gate.end(torrent)

		// Get file size
		fileSize := targetFile.Length()

		// Parse range header
		rangeHeader := c.GetHeader("Range")

		// No Range header: serve the whole file with 200 instead of failing with 416
		if rangeHeader == "" {
			reader := targetFile.NewReader()
			defer reader.Close()
			c.Header("Accept-Ranges", "bytes")
			streamResponse(c, http.StatusOK, fileSize, getContentType(filepath), contextReader{c.Request.Context(), reader})
			return
		}

		start, end, err := rangeparser.ParseRangeHeader(rangeHeader, fileSize)

		if err != nil {
			fmt.Println(err)
			c.Status(http.StatusRequestedRangeNotSatisfiable)
			c.Header("Accept-Ranges", "bytes")
			c.Header("Content-Type", getContentType(filepath))
			c.Header("Content-Range", fmt.Sprintf("bytes */%d", fileSize))
			return
		}

		// Set headers
		c.Status(http.StatusPartialContent)
		c.Header("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		c.Header("Accept-Ranges", "bytes")
		c.Header("Content-Length", fmt.Sprintf("%d", end-start+1))
		c.Header("Content-Type", getContentType(filepath))

		// Create reader for the specific range
		reader := targetFile.NewReader()
		defer reader.Close()
		_, err = reader.Seek(start, io.SeekStart)
		if err != nil {
			c.String(http.StatusInternalServerError, "Failed to seek to position: %v", err)
			return
		}

		// Stream the range
		// Create a limited reader to read only the requested range
		limitedReader := io.LimitReader(contextReader{c.Request.Context(), reader}, end-start+1)
		streamResponse(c, http.StatusPartialContent, end-start+1, getContentType(filepath), limitedReader)
	})

	r.Run(":" + strconv.Itoa(port))
}

func getContentType(filepath string) string {
	ext := strings.ToLower(path.Ext(filepath))
	switch ext {
	case ".mp4":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".mp3":
		return "audio/mpeg"
	case ".wav":
		return "audio/wav"
	default:
		return "application/octet-stream"
	}
}
