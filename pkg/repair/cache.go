package repair

import (
	"errors"
	"sync"

	"github.com/puzpuzpuz/xsync/v4"
	"golang.org/x/sync/singleflight"
)

const maxTorrentResubmitsPerRun = 5

var errTorrentResubmitLimit = errors.New("torrent resubmit limit reached")

type errorCache struct {
	flights  singleflight.Group
	results  *xsync.Map[string, error]
	mu       sync.Mutex
	attempts int
}

func newErrorCache() *errorCache {
	return &errorCache{results: xsync.NewMap[string, error]()}
}

func (c *errorCache) do(key string, operation func() error) error {
	if c == nil || key == "" {
		return operation()
	}
	if result, ok := c.results.Load(key); ok {
		return result
	}
	_, err, _ := c.flights.Do(key, func() (any, error) {
		if result, ok := c.results.Load(key); ok {
			return nil, result
		}
		// Reserve only on the first call for this hash. Failed attempts still count.
		c.mu.Lock()
		if c.attempts == maxTorrentResubmitsPerRun {
			c.mu.Unlock()
			return nil, errTorrentResubmitLimit
		}
		c.attempts++
		c.mu.Unlock()

		result := operation()
		c.results.Store(key, result)
		return nil, result
	})
	return err
}
