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

// Package grpcwire provides a zero-dependency pure-Go protobuf wire codec and
// pooled HTTP/2 gRPC transport for high-throughput jj-server StoreExt, Admin,
// Workspaces, and BackendService RPCs.
package grpcwire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// Protobuf wire types.
const (
	wireVarint = 0
	wire64Bit  = 1
	wireBytes  = 2
	wire32Bit  = 5
)

// Encoder builds a single protobuf wire-format message without external dependencies.
type Encoder struct {
	buf []byte
}

// NewEncoder allocates an Encoder with initial capacity capBytes.
func NewEncoder(capBytes int) *Encoder {
	if capBytes < 0 {
		capBytes = 0
	}
	return &Encoder{buf: make([]byte, 0, capBytes)}
}

// Bytes returns the encoded protobuf wire payload.
func (e *Encoder) Bytes() []byte {
	return e.buf
}

// Reset clears the internal buffer while retaining allocated capacity.
func (e *Encoder) Reset() {
	e.buf = e.buf[:0]
}

// AppendTag appends a protobuf field tag (fieldNumber << 3 | wireType).
func (e *Encoder) AppendTag(fieldNum uint32, wireType uint32) {
	e.buf = binary.AppendUvarint(e.buf, uint64(fieldNum)<<3|uint64(wireType))
}

// AppendVarint appends a varint field when v != 0 or force is true.
func (e *Encoder) AppendVarint(fieldNum uint32, v uint64, force bool) {
	if v == 0 && !force {
		return
	}
	e.AppendTag(fieldNum, wireVarint)
	e.buf = binary.AppendUvarint(e.buf, v)
}

// AppendInt64 appends a signed int64 field encoded as a two's-complement varint.
func (e *Encoder) AppendInt64(fieldNum uint32, v int64, force bool) {
	e.AppendVarint(fieldNum, uint64(v), force)
}

// AppendBool appends a boolean field when v is true or force is true.
func (e *Encoder) AppendBool(fieldNum uint32, v bool, force bool) {
	if !v && !force {
		return
	}
	var val uint64
	if v {
		val = 1
	}
	e.AppendVarint(fieldNum, val, true)
}

// AppendString appends a string field when s != "" or force is true.
func (e *Encoder) AppendString(fieldNum uint32, s string, force bool) {
	if s == "" && !force {
		return
	}
	e.AppendTag(fieldNum, wireBytes)
	e.buf = binary.AppendUvarint(e.buf, uint64(len(s)))
	e.buf = append(e.buf, s...)
}

// AppendBytes appends a bytes or embedded submessage field when b is non-empty or force is true.
// Set force=true for proto3 optional bytes or oneof bytes fields where an empty slice carries presence.
func (e *Encoder) AppendBytes(fieldNum uint32, b []byte, force bool) {
	if len(b) == 0 && !force {
		return
	}
	e.AppendTag(fieldNum, wireBytes)
	e.buf = binary.AppendUvarint(e.buf, uint64(len(b)))
	e.buf = append(e.buf, b...)
}

// Field represents a single decoded protobuf wire field.
type Field struct {
	Number uint32
	Type   uint32
	Varint uint64
	Fixed  uint64
	Bytes  []byte
}

// Float64 interprets a 64-bit fixed field as an IEEE-754 double.
func (f Field) Float64() float64 {
	return math.Float64frombits(f.Fixed)
}

// DecodeFields scans a protobuf wire payload sequentially into Field entries.
func DecodeFields(raw []byte) ([]Field, error) {
	var fields []Field
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, fmt.Errorf("invalid protobuf tag varint at offset %d", pos)
		}
		pos += n
		fieldNum := uint32(tag >> 3)
		wireType := uint32(tag & 0x7)
		if fieldNum == 0 {
			return nil, fmt.Errorf("invalid protobuf field number 0 at offset %d", pos)
		}
		f := Field{Number: fieldNum, Type: wireType}
		switch wireType {
		case wireVarint:
			v, m := binary.Uvarint(raw[pos:])
			if m <= 0 {
				return nil, fmt.Errorf("invalid varint for field %d at offset %d", fieldNum, pos)
			}
			f.Varint = v
			pos += m
		case wire64Bit:
			if pos+8 > len(raw) {
				return nil, fmt.Errorf("truncated 64-bit field %d at offset %d", fieldNum, pos)
			}
			f.Fixed = binary.LittleEndian.Uint64(raw[pos : pos+8])
			pos += 8
		case wireBytes:
			length, m := binary.Uvarint(raw[pos:])
			if m <= 0 {
				return nil, fmt.Errorf("invalid length prefix for field %d at offset %d", fieldNum, pos)
			}
			pos += m
			if length > uint64(len(raw)-pos) {
				return nil, fmt.Errorf("truncated bytes field %d (need %d, have %d)", fieldNum, length, len(raw)-pos)
			}
			end := pos + int(length)
			f.Bytes = raw[pos:end]
			pos = end
		case wire32Bit:
			if pos+4 > len(raw) {
				return nil, fmt.Errorf("truncated 32-bit field %d at offset %d", fieldNum, pos)
			}
			f.Fixed = uint64(binary.LittleEndian.Uint32(raw[pos : pos+4]))
			pos += 4
		default:
			return nil, fmt.Errorf("unsupported protobuf wire type %d for field %d", wireType, fieldNum)
		}
		fields = append(fields, f)
	}
	return fields, nil
}

// FrameGRPC wraps a single protobuf message in the 5-byte gRPC length-prefixed frame.
func FrameGRPC(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = 0 // uncompressed
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

// UnframeGRPC extracts all length-prefixed messages from a gRPC HTTP/2 response body.
func UnframeGRPC(body []byte) ([][]byte, error) {
	var msgs [][]byte
	pos := 0
	for pos < len(body) {
		if pos+5 > len(body) {
			return nil, fmt.Errorf("truncated gRPC frame header at offset %d (%d bytes remain)", pos, len(body)-pos)
		}
		compressed := body[pos]
		if compressed != 0 {
			return nil, fmt.Errorf("compressed gRPC frame (flag=%d) is not supported", compressed)
		}
		msgLen := int(binary.BigEndian.Uint32(body[pos+1 : pos+5]))
		pos += 5
		if msgLen < 0 || pos+msgLen > len(body) {
			return nil, fmt.Errorf("truncated gRPC frame body (need %d, have %d)", msgLen, len(body)-pos)
		}
		msgs = append(msgs, body[pos:pos+msgLen])
		pos += msgLen
	}
	return msgs, nil
}

// ErrEmptyFrame indicates a unary gRPC response returned zero message frames.
var ErrEmptyFrame = errors.New("gRPC unary response contained no message frames")
