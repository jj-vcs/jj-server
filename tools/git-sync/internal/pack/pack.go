// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package pack builds Git Packfile v2 streams with parallel zlib compression
// and bounded-memory chunking for high-throughput git index-pack ingestion.
package pack

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
)

const (
	// DefaultChunkObjects bounds objects buffered per packfile chunk.
	DefaultChunkObjects = 50000
	// DefaultChunkBytes bounds raw uncompressed bytes buffered per packfile chunk.
	DefaultChunkBytes int64 = 128 << 20
)

// Entry is a single uncompressed Git object to encode into a packfile.
type Entry struct {
	Type gitobj.ObjectType
	Body []byte
}

type compressedEntry struct {
	objType  gitobj.ObjectType
	rawLen   int64
	deflated []byte
}

// EncodeObjectHeader encodes a Git packfile v2 variable-length object header
// (3-bit type + 4-bit low size, followed by 7-bit little-endian size chunks).
func EncodeObjectHeader(dst []byte, objType gitobj.ObjectType, size int64) []byte {
	c := byte((uint8(objType)&0x7)<<4) | byte(size&0x0f)
	size >>= 4
	for size > 0 {
		dst = append(dst, c|0x80)
		c = byte(size & 0x7f)
		size >>= 7
	}
	dst = append(dst, c)
	return dst
}

// WritePack encodes entries as a valid Git Packfile v2 stream into w using
// parallel zlib compression (level zlib.BestSpeed when level == 0).
func WritePack(w io.Writer, entries []Entry, workers int, level int) (int64, [20]byte, error) {
	var zeroHash [20]byte
	if workers <= 0 {
		workers = runtime.NumCPU()
		if workers < 1 {
			workers = 1
		}
	}
	if level == 0 {
		level = zlib.BestSpeed
	}
	if len(entries) > int(^uint32(0)) {
		return 0, zeroHash, fmt.Errorf("packfile object count %d overflows uint32", len(entries))
	}

	compressed := make([]compressedEntry, len(entries))
	if len(entries) > 0 {
		if workers > len(entries) {
			workers = len(entries)
		}
		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
			nextIdx  = make(chan int, min(len(entries), workers*4))
		)

		pool := sync.Pool{
			New: func() any {
				zw, _ := zlib.NewWriterLevel(io.Discard, level)
				return zw
			},
		}

		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				zw := pool.Get().(*zlib.Writer)
				defer pool.Put(zw)
				for idx := range nextIdx {
					e := entries[idx]
					var buf bytes.Buffer
					buf.Grow(min(len(e.Body)/2+32, 64*1024))
					zw.Reset(&buf)
					if _, err := zw.Write(e.Body); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("zlib write object %d: %w", idx, err)
						}
						errMu.Unlock()
						continue
					}
					if err := zw.Close(); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("zlib close object %d: %w", idx, err)
						}
						errMu.Unlock()
						continue
					}
					compressed[idx] = compressedEntry{
						objType:  e.Type,
						rawLen:   int64(len(e.Body)),
						deflated: buf.Bytes(),
					}
				}
			}()
		}

		for i := range entries {
			nextIdx <- i
		}
		close(nextIdx)
		wg.Wait()
		if firstErr != nil {
			return 0, zeroHash, firstErr
		}
	}

	bw := bufio.NewWriterSize(w, 256*1024)
	h := sha1.New()
	mw := io.MultiWriter(bw, h)
	var written int64

	// 12-byte PACK v2 header: "PACK" + uint32BE(2) + uint32BE(count).
	var packHdr [12]byte
	copy(packHdr[0:4], "PACK")
	binary.BigEndian.PutUint32(packHdr[4:8], 2)
	binary.BigEndian.PutUint32(packHdr[8:12], uint32(len(entries)))
	n, err := mw.Write(packHdr[:])
	written += int64(n)
	if err != nil {
		return written, zeroHash, fmt.Errorf("write pack header: %w", err)
	}

	var objHdr [16]byte
	for i := range compressed {
		ce := &compressed[i]
		hdr := EncodeObjectHeader(objHdr[:0], ce.objType, ce.rawLen)
		n, err := mw.Write(hdr)
		written += int64(n)
		if err != nil {
			return written, zeroHash, fmt.Errorf("write object %d header: %w", i, err)
		}
		n, err = mw.Write(ce.deflated)
		written += int64(n)
		if err != nil {
			return written, zeroHash, fmt.Errorf("write object %d payload: %w", i, err)
		}
		// Release compressed buffer promptly while streaming large packs.
		ce.deflated = nil
	}

	var trailer [20]byte
	copy(trailer[:], h.Sum(nil))
	n, err = bw.Write(trailer[:])
	written += int64(n)
	if err != nil {
		return written, zeroHash, fmt.Errorf("write pack trailer: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return written, zeroHash, fmt.Errorf("flush pack writer: %w", err)
	}
	return written, trailer, nil
}

// FlushFunc consumes a single complete Packfile v2 stream.
type FlushFunc func(packStream io.Reader, objectCount int, rawBytes int64) error

// Chunker accumulates bounded object batches and flushes each as a valid
// Git Packfile v2 stream so memory stays bounded even across millions of objects.
type Chunker struct {
	maxObjects int
	maxBytes   int64
	workers    int
	level      int
	flushFn    FlushFunc

	buf         []Entry
	bufRawBytes int64

	PacksWritten int
	TotalObjects int64
	TotalRaw     int64
}

// NewChunker creates a bounded-memory packfile chunker.
func NewChunker(maxObjects int, maxBytes int64, workers int, flushFn FlushFunc) *Chunker {
	if maxObjects <= 0 {
		maxObjects = DefaultChunkObjects
	}
	if maxBytes <= 0 {
		maxBytes = DefaultChunkBytes
	}
	if workers <= 0 {
		workers = runtime.NumCPU()
		if workers < 1 {
			workers = 1
		}
	}
	return &Chunker{
		maxObjects: maxObjects,
		maxBytes:   maxBytes,
		workers:    workers,
		level:      zlib.BestSpeed,
		flushFn:    flushFn,
		buf:        make([]Entry, 0, min(maxObjects, 4096)),
	}
}

// Add appends an object to the current chunk and flushes if chunk bounds are reached.
func (c *Chunker) Add(objType gitobj.ObjectType, body []byte) error {
	if c.flushFn == nil {
		return errors.New("pack chunker flush function is nil")
	}
	c.buf = append(c.buf, Entry{Type: objType, Body: body})
	c.bufRawBytes += int64(len(body))
	if len(c.buf) >= c.maxObjects || c.bufRawBytes >= c.maxBytes {
		return c.Flush()
	}
	return nil
}

// Flush encodes any buffered objects into a packfile v2 stream and invokes flushFn.
func (c *Chunker) Flush() error {
	if len(c.buf) == 0 {
		return nil
	}
	entries := c.buf
	rawBytes := c.bufRawBytes
	count := len(entries)
	c.buf = make([]Entry, 0, min(c.maxObjects, 4096))
	c.bufRawBytes = 0

	pr, pw := io.Pipe()
	writeErrCh := make(chan error, 1)
	go func() {
		_, _, err := WritePack(pw, entries, c.workers, c.level)
		_ = pw.CloseWithError(err)
		writeErrCh <- err
	}()

	flushErr := c.flushFn(pr, count, rawBytes)
	_ = pr.Close()
	writeErr := <-writeErrCh
	if flushErr != nil {
		return flushErr
	}
	if writeErr != nil {
		return writeErr
	}

	c.PacksWritten++
	c.TotalObjects += int64(count)
	c.TotalRaw += rawBytes
	return nil
}
