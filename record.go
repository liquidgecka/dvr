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
	"compress/gzip"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
)

func (r *Recorder) openForRecord() error {
	if dir := filepath.Dir(r.filePath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("dvr: create archive directory: %w", err)
		}
	}

	f, err := os.OpenFile(r.filePath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("dvr: open archive for writing: %w", err)
	}

	if err := binary.Write(f, binary.BigEndian, archiveVersion); err != nil {
		_ = f.Close()
		return fmt.Errorf("dvr: write archive version: %w", err)
	}

	gz, err := gzip.NewWriterLevel(f, gzip.BestCompression)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("dvr: create gzip writer: %w", err)
	}

	r.file = f
	r.gzipWriter = gz
	r.tarWriter = tar.NewWriter(gz)
	r.activeStreams = make(map[int]io.Closer)
	return nil
}

func (r *Recorder) record(req *http.Request) (*http.Response, error) {
	var reqBody []byte
	var reqBodyErr error
	hasReqBody := req.Body != nil && req.Body != http.NoBody
	if hasReqBody {
		var reqBuf bytes.Buffer
		_, reqBodyErr = io.Copy(&reqBuf, req.Body)
		reqBody = reqBuf.Bytes()
	}
	if req.Body != nil {
		_ = req.Body.Close()
	}

	// Capture request metadata after draining req.Body so any trailers
	// populated during Body.Read are preserved in both outReq and the archive.
	gobReq := newGobRequest(req)
	gobReq.Body = reqBody
	gobReq.Error.Error = reqBodyErr

	outReq := req.Clone(req.Context())
	if hasReqBody {
		outReq.Body = &bodyReader{
			data: reqBody,
			err:  reqBodyErr,
		}
		outReq.GetBody = nil
	}

	resp, realErr := r.transport.RoundTrip(outReq)
	if resp != nil && (resp.Request == nil || resp.Request == outReq) {
		resp.Request = req
	}

	var announcedKeys []string
	if resp != nil && len(resp.Trailer) > 0 {
		announcedKeys = slices.Sorted(maps.Keys(resp.Trailer))
	}
	gobResp := newGobResponse(resp)
	if gobResp != nil {
		gobResp.HasAnnouncedTrailers = true
		gobResp.AnnouncedTrailerKeys = announcedKeys
	}

	r.mu.Lock()
	if r.closed || r.closing {
		r.mu.Unlock()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, ErrClosed
	}

	seq := r.writerCount
	r.writerCount++

	if resp != nil && resp.Body != nil {
		if rwc, ok := resp.Body.(io.ReadWriteCloser); ok {
			gobResp.Writable = true
			s := &recordingReadWriteCloser{
				recorder: r,
				seq:      seq,
				gobReq:   gobReq,
				gobResp:  gobResp,
				resp:     resp,
				realErr:  realErr,
				rwc:      rwc,
			}
			r.activeStreams[seq] = s
			r.mu.Unlock()
			resp.Body = s
			return resp, realErr
		}

		s := &recordingBody{
			recorder: r,
			seq:      seq,
			gobReq:   gobReq,
			gobResp:  gobResp,
			resp:     resp,
			realErr:  realErr,
			rc:       resp.Body,
		}
		r.activeStreams[seq] = s
		r.mu.Unlock()
		resp.Body = s
		return resp, realErr
	}
	r.mu.Unlock()

	q := &gobQuery{
		Request:  gobReq,
		Response: gobResp,
		Error:    gobError{Error: realErr},
	}
	if err := r.writeQuery(seq, q); err != nil {
		return resp, err
	}

	return resp, realErr
}

func (r *Recorder) unregisterStream(seq int) {
	r.mu.Lock()
	if r.activeStreams != nil {
		delete(r.activeStreams, seq)
	}
	r.mu.Unlock()
}

func (r *Recorder) writeQuery(seq int, q *gobQuery) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(q); err != nil {
		return fmt.Errorf("dvr: encode recorded query: %w", err)
	}

	if r.obfuscator != nil {
		var qCopy gobQuery
		if err := gob.NewDecoder(&buf).Decode(&qCopy); err != nil {
			return fmt.Errorf("dvr: decode query for obfuscation: %w", err)
		}

		rr, err := qCopy.toRequestResponse()
		if err != nil {
			return err
		}
		r.obfuscator(rr)

		qObf := &gobQuery{
			Request:  newGobRequest(rr.Request),
			Response: newGobResponse(rr.Response),
			Error:    gobError{Error: rr.Error},
		}
		if qObf.Request != nil {
			qObf.Request.Body = rr.RequestBody
			qObf.Request.Error.Error = rr.RequestBodyError
		}
		if qObf.Response != nil {
			qObf.Response.Body = rr.ResponseBody
			qObf.Response.Error.Error = rr.ResponseBodyError
			qObf.Response.HasAnnouncedTrailers = rr.hasAnnouncedTrailers
			qObf.Response.AnnouncedTrailerKeys = slices.Clone(rr.announcedTrailerKeys)
			qObf.Response.Writable = rr.writable
			if rr.writable {
				if bytes.Equal(rr.ResponseBody, rr.origResponseBody) {
					qObf.Response.StreamChunks = cloneStreamChunks(rr.streamChunks)
				} else {
					qObf.Response.StreamChunks = []gobStreamChunk{{
						Direction: streamDirRead,
						Data:      bytes.Clone(rr.ResponseBody),
						Error:     gobError{Error: rr.ResponseBodyError},
					}}
				}
			}
		}

		var obfBuf bytes.Buffer
		if err := gob.NewEncoder(&obfBuf).Encode(qObf); err != nil {
			return fmt.Errorf("dvr: encode obfuscated query: %w", err)
		}
		buf = obfBuf
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return ErrClosed
	}

	header := &tar.Header{
		Name:     strconv.Itoa(seq),
		Mode:     0o600,
		Size:     int64(buf.Len()),
		Typeflag: tar.TypeReg,
	}

	if err := r.tarWriter.WriteHeader(header); err != nil {
		return fmt.Errorf("dvr: write tar header: %w", err)
	}
	if _, err := r.tarWriter.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("dvr: write tar body: %w", err)
	}
	if err := r.tarWriter.Flush(); err != nil {
		return fmt.Errorf("dvr: flush tar writer: %w", err)
	}

	return nil
}

type recordingBody struct {
	recorder *Recorder
	seq      int
	gobReq   *gobRequest
	gobResp  *gobResponse
	resp     *http.Response
	realErr  error
	rc       io.ReadCloser

	mu        sync.Mutex
	buf       bytes.Buffer
	readErr   error
	finalized bool

	closeOnce sync.Once
	closeErr  error
}

func (b *recordingBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	b.mu.Lock()
	if !b.finalized {
		if n > 0 {
			b.buf.Write(p[:n])
		}
		if err != nil && !errors.Is(err, io.EOF) {
			b.readErr = err
		}
	}
	b.mu.Unlock()
	return n, err
}

func (b *recordingBody) WriteTo(w io.Writer) (int64, error) {
	var total int64
	buf := make([]byte, 32*1024)
	for {
		n, rerr := b.Read(buf)
		if n > 0 {
			nw, werr := w.Write(buf[:n])
			total += int64(nw)
			if werr != nil {
				return total, werr
			}
			if nw != n {
				return total, io.ErrShortWrite
			}
		}
		if errors.Is(rerr, io.EOF) {
			return total, nil
		}
		if rerr != nil {
			return total, rerr
		}
	}
}

func (b *recordingBody) Close() error {
	b.closeOnce.Do(func() {
		closeErr := b.rc.Close()

		b.mu.Lock()
		b.finalized = true
		bodyBytes := bytes.Clone(b.buf.Bytes())
		bodyErr := b.readErr
		b.mu.Unlock()

		b.recorder.unregisterStream(b.seq)

		if b.gobResp != nil {
			b.gobResp.Trailer = b.resp.Trailer.Clone()
			b.gobResp.Body = bodyBytes
			b.gobResp.Error.Error = bodyErr
		}

		q := &gobQuery{
			Request:  b.gobReq,
			Response: b.gobResp,
			Error:    gobError{Error: b.realErr},
		}
		writeErr := b.recorder.writeQuery(b.seq, q)
		b.closeErr = errors.Join(closeErr, writeErr)
	})
	return b.closeErr
}

type recordingReadWriteCloser struct {
	recorder *Recorder
	seq      int
	gobReq   *gobRequest
	gobResp  *gobResponse
	resp     *http.Response
	realErr  error
	rwc      io.ReadWriteCloser

	mu           sync.Mutex
	readBuf      bytes.Buffer
	readErr      error
	writtenBytes int64
	chunks       []gobStreamChunk
	finalized    bool

	closeOnce sync.Once
	closeErr  error
}

var _ io.ReadWriteCloser = (*recordingReadWriteCloser)(nil)

func (s *recordingReadWriteCloser) Read(p []byte) (int, error) {
	n, err := s.rwc.Read(p)
	s.mu.Lock()
	if !s.finalized {
		afterWrite := s.writtenBytes
		if n > 0 {
			s.readBuf.Write(p[:n])
		}
		if n > 0 || err != nil {
			s.chunks = append(s.chunks, gobStreamChunk{
				Direction:       streamDirRead,
				Data:            bytes.Clone(p[:n]),
				AfterWriteBytes: afterWrite,
				Error:           gobError{Error: err},
			})
		}
		if err != nil && !errors.Is(err, io.EOF) {
			s.readErr = err
		}
	}
	s.mu.Unlock()
	return n, err
}

func (s *recordingReadWriteCloser) Write(p []byte) (int, error) {
	s.mu.Lock()
	if !s.finalized {
		s.writtenBytes += int64(len(p))
	}
	s.mu.Unlock()

	n, err := s.rwc.Write(p)

	s.mu.Lock()
	if !s.finalized {
		if n < len(p) {
			s.writtenBytes -= int64(len(p) - n)
		}
		if n > 0 || err != nil {
			s.chunks = append(s.chunks, gobStreamChunk{
				Direction: streamDirWrite,
				Data:      bytes.Clone(p[:n]),
				Error:     gobError{Error: err},
			})
		}
	}
	s.mu.Unlock()
	return n, err
}

func (s *recordingReadWriteCloser) Close() error {
	s.closeOnce.Do(func() {
		closeErr := s.rwc.Close()

		s.mu.Lock()
		s.finalized = true
		bodyBytes := bytes.Clone(s.readBuf.Bytes())
		bodyErr := s.readErr
		chunks := cloneStreamChunks(s.chunks)
		s.mu.Unlock()

		s.recorder.unregisterStream(s.seq)

		if s.gobResp != nil {
			s.gobResp.Trailer = s.resp.Trailer.Clone()
			s.gobResp.Body = bodyBytes
			s.gobResp.Error.Error = bodyErr
			s.gobResp.Writable = true
			s.gobResp.StreamChunks = chunks
		}

		q := &gobQuery{
			Request:  s.gobReq,
			Response: s.gobResp,
			Error:    gobError{Error: s.realErr},
		}
		writeErr := s.recorder.writeQuery(s.seq, q)
		s.closeErr = errors.Join(closeErr, writeErr)
	})
	return s.closeErr
}
