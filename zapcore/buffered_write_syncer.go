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
	"bufio"
	"sync"
	"time"

	"go.uber.org/multierr"
)

const (
	_defaultBufferSize    = 256 * 1024 // 256 kB
	_defaultFlushInterval = 30 * time.Second
)

// A BufferedWriteSyncer buffers writes in-memory before flushing them.
//
// To use a BufferedWriteSyncer, wrap an existing WriteSyncer in it and call
// Stop when you're done.
type BufferedWriteSyncer struct {
	// WS is the underlying WriteSyncer.
	WS WriteSyncer

	// Size specifies the maximum amount of data the writer will buffer before flushing.
	// Defaults to 256 kB.
	Size int

	// FlushInterval specifies how often the writer should flush its buffer.
	// Defaults to 30 seconds.
	FlushInterval time.Duration

	// Clock is used to control time.
	// Defaults to the system clock.
	Clock Clock

	mu          sync.Mutex
	initialized bool
	stopped     bool
	writer      *bufio.Writer
	ticker      *time.Ticker
	stop        chan struct{}
	done        chan struct{}
}

// Write writes to the buffer.
func (s *BufferedWriteSyncer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return s.WS.Write(p)
	}

	if !s.initialized {
		s.initialize()
	}

	return s.writer.Write(p)
}

// Sync flushes buffered data to the underlying WriteSyncer.
func (s *BufferedWriteSyncer) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.initialized {
		return s.WS.Sync()
	}

	return s.flush()
}

// Stop closes the buffer, flushing any remaining data.
func (s *BufferedWriteSyncer) Stop() error {
	s.mu.Lock()
	if !s.initialized {
		s.mu.Unlock()
		return nil
	}
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	s.ticker.Stop()
	close(s.stop)
	s.mu.Unlock()

	<-s.done

	s.mu.Lock()
	defer s.mu.Unlock()
	s.initialized = false

	return s.flush()
}

func (s *BufferedWriteSyncer) initialize() {
	s.initialized = true

	if s.Size == 0 {
		s.Size = _defaultBufferSize
	}

	if s.FlushInterval == 0 {
		s.FlushInterval = _defaultFlushInterval
	}

	if s.Clock == nil {
		s.Clock = DefaultClock
	}

	s.writer = bufio.NewWriterSize(s.WS, s.Size)
	s.ticker = s.Clock.NewTicker(s.FlushInterval)
	s.stop = make(chan struct{})
	s.done = make(chan struct{})

	go s.run()
}

func (s *BufferedWriteSyncer) run() {
	defer close(s.done)
	for {
		select {
		case <-s.ticker.C:
			s.Sync()
		case <-s.stop:
			return
		}
	}
}

func (s *BufferedWriteSyncer) flush() error {
	err := s.writer.Flush()
	return multierr.Append(err, s.WS.Sync())
}
