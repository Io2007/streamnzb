package unpack

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

type virtualPart struct {
	VirtualStart int64
	VirtualEnd   int64
	VolFile      UnpackableFile
	VolOffset    int64
}

type VirtualStream struct {
	parts     []virtualPart
	totalSize int64
	ctx       context.Context

	mu              sync.Mutex
	offset          int64
	currentReader   io.ReadCloser
	currentPart     int
	closed          bool
	readerStarted   atomic.Bool
	startOnce       sync.Once
	readAheadCancel context.CancelFunc
	closeWg         sync.WaitGroup
}

var liveVirtualStreams atomic.Int64

func LiveVirtualStreams() int64 {
	return liveVirtualStreams.Load()
}

func NewVirtualStream(ctx context.Context, parts []virtualPart, totalSize int64, startOffset int64) *VirtualStream {
	liveVirtualStreams.Add(1)
	vs := &VirtualStream{
		parts:       parts,
		totalSize:   totalSize,
		ctx:         ctx,
		offset:      startOffset,
		currentPart: -1,
	}
	// Eager download pipeline: start fetching immediately on first Read
	return vs
}

func (s *VirtualStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.readLocked(p)
}

func (s *VirtualStream) readLocked(p []byte) (int, error) {
	if s.closed {
		return 0, io.ErrClosedPipe
	}

	if s.offset >= s.totalSize {
		return 0, io.EOF
	}

	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	default:
	}

	part, partIdx := s.findPart(s.offset)
	if part == nil {
		return 0, fmt.Errorf("offset %d not mapped in %d parts", s.offset, len(s.parts))
	}

	if err := s.ensureReader(part, partIdx); err != nil {
		return 0, err
	}

	remaining := part.VirtualEnd - s.offset
	buf := p
	if int64(len(buf)) > remaining {
		buf = buf[:remaining]
	}

	n, err := s.currentReader.Read(buf)
	s.offset += int64(n)

	if err == io.EOF {
		s.closeReaderAsync()

		if s.offset < part.VirtualEnd {
			s.offset = part.VirtualEnd
		}
		if n > 0 {
			return n, nil
		}
		if s.offset < s.totalSize {
			return s.readLocked(p)
		}
		return 0, io.EOF
	}

	return n, err
}

func (s *VirtualStream) Seek(offset int64, whence int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, io.ErrClosedPipe
	}

	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = s.offset + offset
	case io.SeekEnd:
		target = s.totalSize + offset
	default:
		return 0, errors.New("invalid whence")
	}

	if target < 0 || target > s.totalSize {
		return 0, errors.New("seek out of bounds")
	}

	if target == s.offset {
		return target, nil
	}

	part, partIdx := s.findPart(target)
	if part != nil && s.currentReader != nil && s.currentPart == partIdx {
		localOff := target - part.VirtualStart
		volOff := part.VolOffset + localOff

		if seeker, ok := s.currentReader.(io.Seeker); ok {

			currentLocalOff := s.offset - part.VirtualStart
			currentVolOff := part.VolOffset + currentLocalOff
			seekDelta := volOff - currentVolOff
			if seekDelta != 0 {
				_, err := seeker.Seek(seekDelta, io.SeekCurrent)
				if err == nil {
					s.offset = target
					return target, nil
				}
			} else {
				s.offset = target
				return target, nil
			}
		}
	}

	s.closeReaderAsync()
	s.offset = target
	return target, nil
}

func (s *VirtualStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	reader := s.currentReader
	s.currentReader = nil
	s.currentPart = -1
	if s.readAheadCancel != nil {
		s.readAheadCancel()
	}
	s.mu.Unlock()

	// Close reader in background to avoid blocking on in-flight downloads
	if reader != nil {
		s.closeWg.Add(1)
		go func() {
			defer s.closeWg.Done()
			reader.Close()
		}()
	}

	s.closeWg.Wait()
	liveVirtualStreams.Add(-1)
	return nil
}

func (s *VirtualStream) findPart(offset int64) (*virtualPart, int) {
	left, right := 0, len(s.parts)-1
	for left <= right {
		mid := (left + right) / 2
		p := &s.parts[mid]
		if offset >= p.VirtualStart && offset < p.VirtualEnd {
			return p, mid
		}
		if offset < p.VirtualStart {
			right = mid - 1
		} else {
			left = mid + 1
		}
	}
	return nil, -1
}

func (s *VirtualStream) ensureReader(part *virtualPart, partIdx int) error {
	if s.currentReader != nil && s.currentPart == partIdx {
		return nil
	}

	s.closeReaderAsync()

	localOff := s.offset - part.VirtualStart
	volOff := part.VolOffset + localOff

	r, err := part.VolFile.OpenReaderAt(s.ctx, volOff)
	if err != nil {
		return fmt.Errorf("open volume part %d at offset %d: %w", partIdx, volOff, err)
	}

	s.currentReader = r
	s.currentPart = partIdx
	return nil
}

// closeReaderAsync detaches the current reader and closes it in the background.
// This avoids blocking Seek on reader.Close() which may wait for in-flight downloads.
func (s *VirtualStream) closeReaderAsync() {
	if s.currentReader != nil {
		reader := s.currentReader
		s.currentReader = nil
		s.currentPart = -1
		s.closeWg.Add(1)
		go func() {
			defer s.closeWg.Done()
			reader.Close()
		}()
	}
}

func (s *VirtualStream) closeReader() {
	if s.currentReader != nil {
		s.currentReader.Close()
		s.currentReader = nil
		s.currentPart = -1
	}
}
