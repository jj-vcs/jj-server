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

package auth

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

// FileTokenCredentials sends `authorization: Bearer <token>` read from a
// projected ServiceAccount token file. It rereads the file every 30 s, so
// kubelet rotation (at 80% of the token lifetime) takes effect without a restart.
type FileTokenCredentials struct {
	Path string
	// RequireTLS mirrors credentials.PerRPCCredentials.RequireTransportSecurity.
	RequireTLS bool

	mu     sync.Mutex
	cached string
	readAt time.Time
}

// Token returns the current token.
func (t *FileTokenCredentials) Token() (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cached == "" || time.Since(t.readAt) > 30*time.Second {
		b, err := os.ReadFile(t.Path)
		if err != nil {
			return "", fmt.Errorf("read token %s: %w", t.Path, err)
		}
		t.cached = strings.TrimSpace(string(b))
		t.readAt = time.Now()
	}
	return t.cached, nil
}

// GetRequestMetadata implements credentials.PerRPCCredentials.
func (t *FileTokenCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	tok, err := t.Token()
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

// RequireTransportSecurity implements credentials.PerRPCCredentials.
func (t *FileTokenCredentials) RequireTransportSecurity() bool { return t.RequireTLS }
