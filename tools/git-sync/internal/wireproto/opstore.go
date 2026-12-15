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

// Package wireproto decodes commit_store.op_store Operation and View protobuf
// payloads directly from wire format so tools/git-sync stays a self-contained
// Go module without cross-directory replace directives.
package wireproto

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

// Operation is the subset of commit_store.op_store.Operation needed to resolve views.
type Operation struct {
	ViewID  []byte
	Parents [][]byte
}

// RefTarget mirrors commit_store.op_store.RefTarget.
type RefTarget struct {
	Removes [][]byte
	Adds    [][]byte
}

// RemoteRef mirrors commit_store.op_store.RemoteRef.
type RemoteRef struct {
	Target    RefTarget
	IsTracked bool
}

// View mirrors commit_store.op_store.View.
type View struct {
	HeadIDs         [][]byte
	WCCommitIDs     map[string][]byte
	LocalBookmarks  map[string]RefTarget
	RemoteBookmarks map[string]RemoteRef
}

// DecodeOperation decodes a serialized commit_store.op_store.Operation message.
func DecodeOperation(data []byte) (Operation, error) {
	var op Operation
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return op, fmt.Errorf("operation tag at %d: %w", pos, err)
		}
		pos += n
		switch {
		case fieldNum == 1 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return op, fmt.Errorf("operation.view_id: %w", err)
			}
			pos += consumed
			op.ViewID = append([]byte(nil), b...)
		case fieldNum == 2 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return op, fmt.Errorf("operation.parents: %w", err)
			}
			pos += consumed
			op.Parents = append(op.Parents, append([]byte(nil), b...))
		default:
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return op, fmt.Errorf("operation skip field %d: %w", fieldNum, err)
			}
			pos += consumed
		}
	}
	return op, nil
}

// DecodeView decodes a serialized commit_store.op_store.View message.
func DecodeView(data []byte) (View, error) {
	v := View{
		WCCommitIDs:     make(map[string][]byte),
		LocalBookmarks:  make(map[string]RefTarget),
		RemoteBookmarks: make(map[string]RemoteRef),
	}
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return v, fmt.Errorf("view tag at %d: %w", pos, err)
		}
		pos += n
		switch {
		case fieldNum == 1 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return v, fmt.Errorf("view.head_ids: %w", err)
			}
			pos += consumed
			v.HeadIDs = append(v.HeadIDs, append([]byte(nil), b...))
		case fieldNum == 2 && wireType == wireBytes:
			entry, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return v, fmt.Errorf("view.wc_commit_ids: %w", err)
			}
			pos += consumed
			k, val, err := decodeStringBytesEntry(entry)
			if err != nil {
				return v, fmt.Errorf("view.wc_commit_ids entry: %w", err)
			}
			v.WCCommitIDs[k] = val
		case fieldNum == 3 && wireType == wireBytes:
			entry, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return v, fmt.Errorf("view.local_bookmarks: %w", err)
			}
			pos += consumed
			k, valBytes, err := decodeStringBytesEntry(entry)
			if err != nil {
				return v, fmt.Errorf("view.local_bookmarks entry: %w", err)
			}
			rt, err := decodeRefTarget(valBytes)
			if err != nil {
				return v, fmt.Errorf("view.local_bookmarks[%q]: %w", k, err)
			}
			v.LocalBookmarks[k] = rt
		case fieldNum == 4 && wireType == wireBytes:
			entry, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return v, fmt.Errorf("view.remote_bookmarks: %w", err)
			}
			pos += consumed
			k, valBytes, err := decodeStringBytesEntry(entry)
			if err != nil {
				return v, fmt.Errorf("view.remote_bookmarks entry: %w", err)
			}
			rr, err := decodeRemoteRef(valBytes)
			if err != nil {
				return v, fmt.Errorf("view.remote_bookmarks[%q]: %w", k, err)
			}
			v.RemoteBookmarks[k] = rr
		default:
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return v, fmt.Errorf("view skip field %d: %w", fieldNum, err)
			}
			pos += consumed
		}
	}
	return v, nil
}

func decodeStringBytesEntry(data []byte) (string, []byte, error) {
	var key string
	var val []byte
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return "", nil, err
		}
		pos += n
		switch {
		case fieldNum == 1 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return "", nil, err
			}
			pos += consumed
			key = string(b)
		case fieldNum == 2 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return "", nil, err
			}
			pos += consumed
			val = append([]byte(nil), b...)
		default:
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return "", nil, err
			}
			pos += consumed
		}
	}
	return key, val, nil
}

func decodeRefTarget(data []byte) (RefTarget, error) {
	var rt RefTarget
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return rt, err
		}
		pos += n
		switch {
		case fieldNum == 1 && wireType == wireBytes:
			termBytes, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return rt, err
			}
			pos += consumed
			cid, err := decodeRefTargetTerm(termBytes)
			if err != nil {
				return rt, err
			}
			rt.Removes = append(rt.Removes, cid)
		case fieldNum == 2 && wireType == wireBytes:
			termBytes, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return rt, err
			}
			pos += consumed
			cid, err := decodeRefTargetTerm(termBytes)
			if err != nil {
				return rt, err
			}
			rt.Adds = append(rt.Adds, cid)
		default:
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return rt, err
			}
			pos += consumed
		}
	}
	return rt, nil
}

func decodeRefTargetTerm(data []byte) ([]byte, error) {
	var cid []byte
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return nil, err
		}
		pos += n
		if fieldNum == 1 && wireType == wireBytes {
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return nil, err
			}
			pos += consumed
			cid = append([]byte(nil), b...)
		} else {
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return nil, err
			}
			pos += consumed
		}
	}
	return cid, nil
}

func decodeRemoteRef(data []byte) (RemoteRef, error) {
	var rr RemoteRef
	pos := 0
	for pos < len(data) {
		fieldNum, wireType, n, err := consumeTag(data[pos:])
		if err != nil {
			return rr, err
		}
		pos += n
		switch {
		case fieldNum == 1 && wireType == wireBytes:
			b, consumed, err := consumeBytes(data[pos:])
			if err != nil {
				return rr, err
			}
			pos += consumed
			rt, err := decodeRefTarget(b)
			if err != nil {
				return rr, err
			}
			rr.Target = rt
		case fieldNum == 2 && wireType == wireVarint:
			v, consumed := binary.Uvarint(data[pos:])
			if consumed <= 0 {
				return rr, errors.New("invalid varint for is_tracked")
			}
			pos += consumed
			rr.IsTracked = v != 0
		default:
			consumed, err := skipValue(data[pos:], wireType)
			if err != nil {
				return rr, err
			}
			pos += consumed
		}
	}
	return rr, nil
}

// EncodeOperation encodes an Operation message (primarily for tests).
func EncodeOperation(op Operation) []byte {
	var out []byte
	if len(op.ViewID) > 0 {
		out = appendBytesField(out, 1, op.ViewID)
	}
	for _, p := range op.Parents {
		out = appendBytesField(out, 2, p)
	}
	return out
}

// EncodeView encodes a View message (primarily for tests).
func EncodeView(v View) []byte {
	var out []byte
	for _, h := range v.HeadIDs {
		out = appendBytesField(out, 1, h)
	}
	for ws, cid := range v.WCCommitIDs {
		var entry []byte
		entry = appendBytesField(entry, 1, []byte(ws))
		entry = appendBytesField(entry, 2, cid)
		out = appendBytesField(out, 2, entry)
	}
	for name, rt := range v.LocalBookmarks {
		var rtBytes []byte
		for _, rem := range rt.Removes {
			term := appendBytesField(nil, 1, rem)
			rtBytes = appendBytesField(rtBytes, 1, term)
		}
		for _, add := range rt.Adds {
			term := appendBytesField(nil, 1, add)
			rtBytes = appendBytesField(rtBytes, 2, term)
		}
		var entry []byte
		entry = appendBytesField(entry, 1, []byte(name))
		entry = appendBytesField(entry, 2, rtBytes)
		out = appendBytesField(out, 3, entry)
	}
	return out
}

func appendBytesField(dst []byte, fieldNum uint64, val []byte) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|wireBytes)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}

func consumeTag(data []byte) (fieldNum uint64, wireType uint64, n int, err error) {
	v, n := binary.Uvarint(data)
	if n <= 0 {
		return 0, 0, 0, errors.New("truncated or invalid varint tag")
	}
	fieldNum = v >> 3
	wireType = v & 0x7
	if fieldNum == 0 {
		return 0, 0, 0, errors.New("invalid protobuf field number 0")
	}
	return fieldNum, wireType, n, nil
}

func consumeBytes(data []byte) ([]byte, int, error) {
	length, n := binary.Uvarint(data)
	if n <= 0 {
		return nil, 0, errors.New("truncated or invalid length prefix")
	}
	end := uint64(n) + length
	if end < uint64(n) || end > uint64(len(data)) {
		return nil, 0, fmt.Errorf("length-delimited field length %d exceeds buffer %d", length, len(data)-n)
	}
	return data[n:int(end)], int(end), nil
}

func skipValue(data []byte, wireType uint64) (int, error) {
	switch wireType {
	case wireVarint:
		_, n := binary.Uvarint(data)
		if n <= 0 {
			return 0, errors.New("invalid varint")
		}
		return n, nil
	case wireFixed64:
		if len(data) < 8 {
			return 0, errors.New("truncated fixed64")
		}
		return 8, nil
	case wireBytes:
		_, n, err := consumeBytes(data)
		return n, err
	case wireFixed32:
		if len(data) < 4 {
			return 0, errors.New("truncated fixed32")
		}
		return 4, nil
	default:
		return 0, fmt.Errorf("unsupported protobuf wire type %d", wireType)
	}
}
