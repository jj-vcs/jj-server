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

package wireproto

import (
	"bytes"
	"testing"
)

func TestOperationAndViewRoundTrip(t *testing.T) {
	viewID := bytes.Repeat([]byte{0x42}, 16)
	parentOp := bytes.Repeat([]byte{0x11}, 16)

	opBytes := EncodeOperation(Operation{
		ViewID:  viewID,
		Parents: [][]byte{parentOp},
	})
	// Append an unknown field (field 9, varint 123) to verify forward compatibility.
	opBytes = append(opBytes, (9<<3)|wireVarint, 123)

	decodedOp, err := DecodeOperation(opBytes)
	if err != nil {
		t.Fatalf("DecodeOperation: %v", err)
	}
	if !bytes.Equal(decodedOp.ViewID, viewID) {
		t.Fatalf("ViewID mismatch: got %x want %x", decodedOp.ViewID, viewID)
	}
	if len(decodedOp.Parents) != 1 || !bytes.Equal(decodedOp.Parents[0], parentOp) {
		t.Fatalf("Parents mismatch: got %x", decodedOp.Parents)
	}

	c1 := bytes.Repeat([]byte{0xaa}, 20)
	c2 := bytes.Repeat([]byte{0xbb}, 20)
	c3 := bytes.Repeat([]byte{0xcc}, 20)

	viewBytes := EncodeView(View{
		HeadIDs:     [][]byte{c1, c2},
		WCCommitIDs: map[string][]byte{"default": c2},
		LocalBookmarks: map[string]RefTarget{
			"main":     {Adds: [][]byte{c1}},
			"conflict": {Removes: [][]byte{c1}, Adds: [][]byte{c2, c3}},
		},
	})
	decodedView, err := DecodeView(viewBytes)
	if err != nil {
		t.Fatalf("DecodeView: %v", err)
	}
	if len(decodedView.HeadIDs) != 2 || !bytes.Equal(decodedView.HeadIDs[0], c1) || !bytes.Equal(decodedView.HeadIDs[1], c2) {
		t.Fatalf("HeadIDs mismatch: %x", decodedView.HeadIDs)
	}
	if !bytes.Equal(decodedView.WCCommitIDs["default"], c2) {
		t.Fatalf("WCCommitIDs mismatch: %x", decodedView.WCCommitIDs["default"])
	}
	mainRT := decodedView.LocalBookmarks["main"]
	if len(mainRT.Removes) != 0 || len(mainRT.Adds) != 1 || !bytes.Equal(mainRT.Adds[0], c1) {
		t.Fatalf("main bookmark mismatch: %+v", mainRT)
	}
	confRT := decodedView.LocalBookmarks["conflict"]
	if len(confRT.Removes) != 1 || len(confRT.Adds) != 2 {
		t.Fatalf("conflict bookmark mismatch: %+v", confRT)
	}

	if _, err := DecodeOperation([]byte{0xff, 0xff}); err == nil {
		t.Fatalf("expected error on truncated protobuf varint")
	}
}
