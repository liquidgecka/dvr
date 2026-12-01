// Copyright 2014 Orchestrate, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dvr

import (
	"archive/tar"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"sync"
)

// DefaultMatcher matches an incoming request (left) against an unconsumed
// recorded entry (right) by comparing HTTP method, URL components, request
// body bytes, headers, and trailers. Once matched, right.UserData is set to
// prevent matching the same recorded entry twice.
func DefaultMatcher(left, right *RequestResponse) bool {
	if left == nil || right == nil || right.UserData != nil {
		return false
	}
	if left.Request == nil || right.Request == nil {
		return false
	}

	lreq := left.Request
	rreq := right.Request

	if effectiveMethod(lreq.Method) != effectiveMethod(rreq.Method) {
		return false
	}

	if lreq.URL == nil || rreq.URL == nil {
		return false
	}
	if lreq.URL.Scheme != rreq.URL.Scheme ||
		lreq.URL.Opaque != rreq.URL.Opaque ||
		lreq.URL.Host != rreq.URL.Host ||
		lreq.URL.Path != rreq.URL.Path ||
		lreq.URL.RawPath != rreq.URL.RawPath ||
		lreq.URL.RawQuery != rreq.URL.RawQuery ||
		lreq.URL.Fragment != rreq.URL.Fragment {
		return false
	}

	if !userInfoEqual(lreq.URL.User, rreq.URL.User) {
		return false
	}

	if !bytes.Equal(left.RequestBody, right.RequestBody) {
		return false
	}

	if !headersEqual(lreq.Header, rreq.Header) {
		return false
	}
	if !headersEqual(lreq.Trailer, rreq.Trailer) {
		return false
	}

	right.UserData = struct{}{}
	return true
}

func effectiveMethod(method string) string {
	if method == "" {
		return http.MethodGet
	}
	return method
}

func userInfoEqual(a, b *url.Userinfo) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.String() == b.String()
}

func headersEqual(a, b http.Header) bool {
	return maps.EqualFunc(a, b, slices.Equal[[]string])
}

func (r *Recorder) loadForReplay() error {
	f, err := os.Open(r.filePath)
	if err != nil {
		return fmt.Errorf("dvr: open archive for reading: %w", err)
	}
	defer func() { _ = f.Close() }()

	var version uint32
	if err := binary.Read(f, binary.BigEndian, &version); err != nil {
		return fmt.Errorf("dvr: read archive version: %w", err)
	}
	if version != archiveVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}

	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("dvr: open gzip reader: %w", err)
	}
	defer func() { _ = gz.Close() }()

	type indexedEntry struct {
		seq    int
		hasSeq bool
		order  int
		rr     *RequestResponse
	}

	tr := tar.NewReader(gz)
	var indexed []indexedEntry
	for order := 0; ; order++ {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("dvr: read archive entry: %w", err)
		}

		var q gobQuery
		if err := gob.NewDecoder(tr).Decode(&q); err != nil {
			return fmt.Errorf("dvr: decode archive entry: %w", err)
		}

		rr, err := q.toRequestResponse()
		if err != nil {
			return err
		}

		seq, seqErr := strconv.Atoi(hdr.Name)
		indexed = append(indexed, indexedEntry{
			seq:    seq,
			hasSeq: seqErr == nil,
			order:  order,
			rr:     rr,
		})
	}

	slices.SortStableFunc(indexed, func(a, b indexedEntry) int {
		if a.hasSeq && b.hasSeq {
			return cmp.Compare(a.seq, b.seq)
		}
		return cmp.Compare(a.order, b.order)
	})

	entries := make([]*RequestResponse, len(indexed))
	for i, item := range indexed {
		entries[i] = item.rr
	}
	r.entries = entries
	return nil
}

func (r *Recorder) replay(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}

	var reqBuf bytes.Buffer
	var reqBodyErr error
	if req.Body != nil && req.Body != http.NoBody {
		_, reqBodyErr = io.Copy(&reqBuf, req.Body)
	}
	if req.Body != nil {
		_ = req.Body.Close()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed || r.closing {
		return nil, ErrClosed
	}

	rrSource := &RequestResponse{
		Request:          req,
		RequestBody:      reqBuf.Bytes(),
		RequestBodyError: reqBodyErr,
	}

	var rrMatch *RequestResponse
	for _, rr := range r.entries {
		if r.matcher(rrSource, rr) {
			rrMatch = rr
			break
		}
	}

	if rrMatch == nil {
		var rawURL string
		if req.URL != nil {
			rawURL = req.URL.String()
		}
		return nil, &NoMatchError{
			Method:  effectiveMethod(req.Method),
			URL:     rawURL,
			Header:  req.Header.Clone(),
			Trailer: req.Trailer.Clone(),
			Body:    bytes.Clone(reqBuf.Bytes()),
		}
	}

	if rrMatch.Response == nil {
		return nil, rrMatch.Error
	}

	resp := new(http.Response)
	*resp = *rrMatch.Response
	if rrMatch.Response.Header != nil {
		resp.Header = rrMatch.Response.Header.Clone()
	} else {
		resp.Header = make(http.Header)
	}
	resp.Request = req

	finalTrailers := rrMatch.Response.Trailer.Clone()
	var populateTrailers func()
	if rrMatch.hasAnnouncedTrailers {
		if len(rrMatch.announcedTrailerKeys) > 0 {
			resp.Trailer = make(http.Header, len(rrMatch.announcedTrailerKeys))
			for _, k := range rrMatch.announcedTrailerKeys {
				resp.Trailer[k] = nil
			}
		} else {
			resp.Trailer = nil
		}
		var trailerOnce sync.Once
		populateTrailers = func() {
			trailerOnce.Do(func() {
				if len(finalTrailers) == 0 {
					return
				}
				if resp.Trailer == nil {
					resp.Trailer = finalTrailers.Clone()
					return
				}
				maps.Copy(resp.Trailer, finalTrailers.Clone())
			})
		}
	} else {
		resp.Trailer = finalTrailers
	}

	if rrMatch.writable {
		resp.Body = newReplayReadWriteCloser(
			req.Context(),
			rrMatch.streamChunks,
			rrMatch.ResponseBody,
			rrMatch.ResponseBodyError,
			populateTrailers,
		)
	} else {
		resp.Body = &bodyReader{
			data:     rrMatch.ResponseBody,
			err:      rrMatch.ResponseBodyError,
			onFinish: populateTrailers,
		}
	}

	return resp, rrMatch.Error
}

type bodyReader struct {
	offset   int
	data     []byte
	err      error
	onFinish func()
}

func (b *bodyReader) finish() {
	if b.onFinish != nil {
		b.onFinish()
	}
}

func (b *bodyReader) Read(p []byte) (int, error) {
	if b.offset >= len(b.data) {
		b.finish()
		if b.err == nil {
			return 0, io.EOF
		}
		return 0, b.err
	}
	n := copy(p, b.data[b.offset:])
	b.offset += n
	return n, nil
}

func (b *bodyReader) WriteTo(w io.Writer) (int64, error) {
	var total int64
	if b.offset < len(b.data) {
		n, err := w.Write(b.data[b.offset:])
		b.offset += n
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
	if b.offset >= len(b.data) {
		b.finish()
	}
	return total, b.err
}

func (b *bodyReader) Close() error {
	b.finish()
	return nil
}

type replayReadChunk struct {
	data            []byte
	err             error
	afterWriteBytes int64
}

type replayWriteChunk struct {
	data []byte
	err  error
}

type replayReadWriteCloser struct {
	mu       sync.Mutex
	cond     *sync.Cond
	onFinish func()
	stopCtx  func() bool

	readChunks   []replayReadChunk
	readIdx      int
	readOffset   int
	writeChunks  []replayWriteChunk
	writeIdx     int
	writeOffset  int
	writtenBytes int64

	closed  bool
	ctxDone bool
	ctxErr  error
}

var _ io.ReadWriteCloser = (*replayReadWriteCloser)(nil)

func newReplayReadWriteCloser(
	ctx context.Context,
	chunks []gobStreamChunk,
	fallbackBody []byte,
	fallbackErr error,
	onFinish func(),
) *replayReadWriteCloser {
	s := &replayReadWriteCloser{
		onFinish: onFinish,
	}
	s.cond = sync.NewCond(&s.mu)

	for _, c := range chunks {
		switch c.Direction {
		case streamDirRead:
			s.readChunks = append(s.readChunks, replayReadChunk{
				data:            bytes.Clone(c.Data),
				err:             c.Error.Error,
				afterWriteBytes: c.AfterWriteBytes,
			})
		case streamDirWrite:
			s.writeChunks = append(s.writeChunks, replayWriteChunk{
				data: bytes.Clone(c.Data),
				err:  c.Error.Error,
			})
		}
	}
	if len(chunks) == 0 && (len(fallbackBody) > 0 || fallbackErr != nil) {
		s.readChunks = []replayReadChunk{{
			data: bytes.Clone(fallbackBody),
			err:  fallbackErr,
		}}
	}

	if ctx != nil {
		s.stopCtx = context.AfterFunc(ctx, func() {
			s.mu.Lock()
			s.ctxDone = true
			s.ctxErr = ctx.Err()
			s.cond.Broadcast()
			s.mu.Unlock()
		})
	}

	return s
}

func (s *replayReadWriteCloser) finish() {
	if s.onFinish != nil {
		s.onFinish()
	}
}

func (s *replayReadWriteCloser) Read(p []byte) (int, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, net.ErrClosed
	}
	if s.readIdx >= len(s.readChunks) {
		s.mu.Unlock()
		s.finish()
		return 0, io.EOF
	}

	cur := &s.readChunks[s.readIdx]
	for s.writtenBytes < cur.afterWriteBytes && !s.closed && !s.ctxDone {
		s.cond.Wait()
	}
	if s.closed {
		s.mu.Unlock()
		return 0, net.ErrClosed
	}
	if s.ctxDone {
		err := s.ctxErr
		s.mu.Unlock()
		return 0, err
	}

	n := copy(p, cur.data[s.readOffset:])
	s.readOffset += n
	if s.readOffset >= len(cur.data) {
		err := cur.err
		s.readIdx++
		s.readOffset = 0
		done := s.readIdx >= len(s.readChunks) || errors.Is(err, io.EOF)
		s.mu.Unlock()
		if done {
			s.finish()
		}
		return n, err
	}

	s.mu.Unlock()
	return n, nil
}

func (s *replayReadWriteCloser) Write(p []byte) (int, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, net.ErrClosed
	}

	written := 0
	for written < len(p) && s.writeIdx < len(s.writeChunks) {
		wc := &s.writeChunks[s.writeIdx]
		avail := len(wc.data) - s.writeOffset
		take := min(len(p)-written, avail)
		written += take
		s.writeOffset += take
		s.writtenBytes += int64(take)

		if s.writeOffset >= len(wc.data) {
			wErr := wc.err
			s.writeIdx++
			s.writeOffset = 0
			if wErr != nil {
				s.cond.Broadcast()
				s.mu.Unlock()
				return written, wErr
			}
		}
	}

	if written < len(p) {
		rem := len(p) - written
		s.writtenBytes += int64(rem)
		written = len(p)
	}

	s.cond.Broadcast()
	s.mu.Unlock()
	return written, nil
}

func (s *replayReadWriteCloser) Close() error {
	s.mu.Lock()
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()

	if s.stopCtx != nil {
		s.stopCtx()
	}
	s.finish()
	return nil
}
