// Copyright (c) 2021 Uber Technologies, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

package zapcore

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBufferedWriteSyncer(t *testing.T) {
	ts := time.Unix(0, 0)
	clock := NewMockClock()
	clock.Set(ts)

	// A basic spy WriteSyncer.
	var (
		writeCount int
		syncCount  int
		buf        bytes.Buffer
	)
	spy := &spyWriteSyncer{
		WriteFunc: func(p []byte) (int, error) {
			writeCount++
			return buf.Write(p)
		},
		SyncFunc: func() error {
			syncCount++
			return nil
		},
	}

	// Create a BufferedWriteSyncer.
	bws := &BufferedWriteSyncer{
		WS:            spy,
		Size:          10,
		FlushInterval: 10 * time.Second,
		Clock:         clock,
	}
	defer bws.Stop()

	// Write some data.
	n, err := bws.Write([]byte("foo"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")
	assert.Equal(t, 3, n, "unexpected number of bytes written")
	assert.Equal(t, 0, writeCount, "data should be buffered, not written immediately")

	// Write more data to trigger a flush.
	n, err = bws.Write([]byte("barbaz"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")
	assert.Equal(t, 6, n, "unexpected number of bytes written")
	assert.Equal(t, 0, writeCount, "data should be buffered, not written immediately")

	n, err = bws.Write([]byte("qux"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")
	assert.Equal(t, 3, n, "unexpected number of bytes written")
	assert.Equal(t, 1, writeCount, "data should be flushed")
	assert.Equal(t, "foobarbaz", buf.String(), "unexpected data in buffer")

	// Advance clock to trigger a flush.
	clock.Add(10 * time.Second)
	// Wait for the background goroutine to run.
	time.Sleep(10 * time.Millisecond)
	assert.Equal(t, 2, writeCount, "data should be flushed")
	assert.Equal(t, "foobarbazqux", buf.String(), "unexpected data in buffer")

	// Sync should flush.
	n, err = bws.Write([]byte("foo"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")
	assert.Equal(t, 3, n, "unexpected number of bytes written")
	assert.Equal(t, 2, writeCount, "data should be buffered")
	err = bws.Sync()
	require.NoError(t, err, "unexpected error syncing BufferedWriteSyncer")
	assert.Equal(t, 3, writeCount, "data should be flushed")
	assert.Equal(t, "foobarbazquxfoo", buf.String(), "unexpected data in buffer")
}

func TestBufferedWriteSyncer_Stop(t *testing.T) {
	// A basic spy WriteSyncer.
	var (
		writeCount int
		syncCount  int
		buf        bytes.Buffer
	)
	spy := &spyWriteSyncer{
		WriteFunc: func(p []byte) (int, error) {
			writeCount++
			return buf.Write(p)
		},
		SyncFunc: func() error {
			syncCount++
			return nil
		},
	}

	// Create a BufferedWriteSyncer.
	bws := &BufferedWriteSyncer{
		WS:            spy,
		Size:          10,
		FlushInterval: 10 * time.Second,
	}

	// Write some data.
	n, err := bws.Write([]byte("foo"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")
	assert.Equal(t, 3, n, "unexpected number of bytes written")
	assert.Equal(t, 0, writeCount, "data should be buffered, not written immediately")

	// Stop should flush.
	err = bws.Stop()
	require.NoError(t, err, "unexpected error stopping BufferedWriteSyncer")
	assert.Equal(t, 1, writeCount, "data should be flushed")
	assert.Equal(t, "foo", buf.String(), "unexpected data in buffer")
}

func TestBufferedWriteSyncer_Error(t *testing.T) {
	// A spy WriteSyncer that returns errors.
	spy := &spyWriteSyncer{
		WriteFunc: func(p []byte) (int, error) {
			return 0, errors.New("write error")
		},
		SyncFunc: func() error {
			return errors.New("sync error")
		},
	}

	// Create a BufferedWriteSyncer.
	bws := &BufferedWriteSyncer{
		WS:            spy,
		Size:          10,
		FlushInterval: 10 * time.Second,
	}

	// Write some data.
	_, err := bws.Write([]byte("foo"))
	require.NoError(t, err, "unexpected error writing to BufferedWriteSyncer")

	// Stop should return error.
	err = bws.Stop()
	require.Error(t, err, "expected error stopping BufferedWriteSyncer")
}

func TestBufferedWriteSyncer_StopRace(t *testing.T) {
	type raceSpy struct {
		mu  sync.Mutex
		buf bytes.Buffer
	}

	spy := &raceSpy{}

	ws := &spyWriteSyncer{
		WriteFunc: func(p []byte) (int, error) {
			spy.mu.Lock()
			defer spy.mu.Unlock()
			return spy.buf.Write(p)
		},
		SyncFunc: func() error {
			return nil
		},
	}

	bws := &BufferedWriteSyncer{
		WS:            ws,
		Size:          128,
		FlushInterval: time.Millisecond,
	}

	var (
		wg          sync.WaitGroup
		writeCount  = 500
		workerCount = 10
		totalBytes  int64
	)

	wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < writeCount; j++ {
				data := []byte(fmt.Sprintf("worker %d write %d\n", workerID, j))
				n, err := bws.Write(data)
				if err == nil {
					atomic.AddInt64(&totalBytes, int64(n))
				}
				time.Sleep(time.Microsecond)
			}
		}(i)
	}

	time.Sleep(2 * time.Millisecond)
	err := bws.Stop()
	require.NoError(t, err)

	wg.Wait()

	spy.mu.Lock()
	spyLen := int64(spy.buf.Len())
	spy.mu.Unlock()

	assert.Equal(t, atomic.LoadInt64(&totalBytes), spyLen, "total bytes written should match bytes received by underlying WriteSyncer")
}
