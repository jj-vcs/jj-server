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

// Package store reads jj-server Git objects and repository operation views
// directly from CNPG PostgreSQL 17 (cc_objects, cc_repos, cc_op_heads,
// cc_operations, cc_views) and MinIO/S3 (blob_key).
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
	"jjserver.io/jjserver/tools/git-sync/internal/wireproto"
)

var tablePrefixRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// RawObject is a single verified Git object read from cc_objects (+ MinIO if spilled).
type RawObject struct {
	OID       gitobj.OID
	Type      gitobj.ObjectType
	CCKind    string
	Body      []byte
	SizeBytes int64
	Spilled   bool
}

// BlobFetcher downloads offloaded cc_objects payloads by MinIO/S3 blob_key.
type BlobFetcher interface {
	Fetch(ctx context.Context, key string) ([]byte, error)
}

// ObjectStore abstracts reading Git objects and repository refs from jj-server storage.
type ObjectStore interface {
	ProjectFormat(ctx context.Context, projectID string) (string, error)
	DiscoverRefs(ctx context.Context, projectID, repoID, branch string, allBookmarks, syncHeads bool) (map[string]gitobj.OID, error)
	GetObjectsBatch(ctx context.Context, projectID string, oids []gitobj.OID) ([]RawObject, error)
	StreamAllObjects(ctx context.Context, projectID string, batchSize int, fn func([]RawObject) error) error
	Close()
}

// MinIOBlobStore fetches offloaded blobs from MinIO/S3 using path-style requests.
type MinIOBlobStore struct {
	client      *minio.Client
	bucket      string
	maxAttempts int
}

// DefaultMinIORegion matches jj-server's DEFAULT_S3_REGION ("us-east-1").
const DefaultMinIORegion = "us-east-1"

// NewMinIOBlobStore constructs a MinIO/S3 blob fetcher using DefaultMinIORegion.
func NewMinIOBlobStore(endpoint, bucket, accessKey, secretKey string, useSSL bool) (*MinIOBlobStore, error) {
	return NewMinIOBlobStoreWithRegion(endpoint, bucket, accessKey, secretKey, DefaultMinIORegion, useSSL)
}

// NewMinIOBlobStoreWithRegion constructs a path-style MinIO/S3 blob fetcher with an explicit SigV4 region
// (avoiding extra GetBucketLocation round-trips).
func NewMinIOBlobStoreWithRegion(endpoint, bucket, accessKey, secretKey, region string, useSSL bool) (*MinIOBlobStore, error) {
	raw := strings.TrimSpace(endpoint)
	if raw == "" {
		return nil, errors.New("minio endpoint must not be empty")
	}
	trimmedBucket := strings.TrimSpace(bucket)
	if trimmedBucket == "" {
		return nil, errors.New("minio bucket must not be empty")
	}
	trimmedRegion := strings.TrimSpace(region)
	if trimmedRegion == "" {
		trimmedRegion = DefaultMinIORegion
	}

	host := raw
	secure := useSSL
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("parse minio endpoint %q: %w", raw, err)
		}
		if u.Host == "" {
			return nil, fmt.Errorf("minio endpoint %q missing host", raw)
		}
		host = u.Host
		switch strings.ToLower(u.Scheme) {
		case "https":
			secure = true
		case "http":
			secure = false
		default:
			return nil, fmt.Errorf("unsupported minio endpoint scheme %q", u.Scheme)
		}
	}

	cli, err := minio.New(host, &minio.Options{
		Creds:        credentials.NewStaticV4(accessKey, secretKey, ""),
		Region:       trimmedRegion,
		Secure:       secure,
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, fmt.Errorf("init minio client: %w", err)
	}
	return &MinIOBlobStore{
		client:      cli,
		bucket:      trimmedBucket,
		maxAttempts: 3,
	}, nil
}

// Fetch reads the full payload for key from MinIO/S3 with bounded retries.
func (m *MinIOBlobStore) Fetch(ctx context.Context, key string) ([]byte, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(key), "/")
	if trimmed == "" {
		return nil, errors.New("blob_key must not be empty")
	}
	attempts := max(m.maxAttempts, 1)
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			delay := time.Duration(100<<uint(attempt-1)) * time.Millisecond
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}
		obj, err := m.client.GetObject(ctx, m.bucket, trimmed, minio.GetObjectOptions{})
		if err != nil {
			lastErr = fmt.Errorf("s3 get %s/%s: %w", m.bucket, trimmed, err)
			continue
		}
		data, readErr := io.ReadAll(obj)
		_ = obj.Close()
		if readErr == nil {
			return data, nil
		}
		lastErr = fmt.Errorf("s3 read %s/%s: %w", m.bucket, trimmed, readErr)
	}
	return nil, lastErr
}

// PGMinIOConfig configures a PostgreSQL + MinIO ObjectStore.
type PGMinIOConfig struct {
	PGDSN         string
	TablePrefix   string
	Blobs         BlobFetcher
	S3Concurrency int
	VerifyHashes  bool
	MaxConns      int32
}

// PGMinIOStore reads Git objects directly from CNPG PostgreSQL 17 and MinIO/S3.
type PGMinIOStore struct {
	pool          *pgxpool.Pool
	prefix        string
	blobs         BlobFetcher
	s3Concurrency int
	verifyHashes  bool
}

// NewPGMinIOStore opens a pgxpool connection to PostgreSQL and returns a PGMinIOStore.
func NewPGMinIOStore(ctx context.Context, cfg PGMinIOConfig) (*PGMinIOStore, error) {
	dsn := strings.TrimSpace(cfg.PGDSN)
	if dsn == "" {
		return nil, errors.New("pg-dsn must not be empty")
	}
	prefix := strings.TrimSpace(cfg.TablePrefix)
	if prefix == "" {
		prefix = "cc_"
	}
	if !tablePrefixRe.MatchString(prefix) {
		return nil, fmt.Errorf("invalid table prefix %q", prefix)
	}
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pg-dsn: %w", err)
	}
	if cfg.MaxConns > 0 {
		poolCfg.MaxConns = cfg.MaxConns
	} else {
		// Keep default pool modest to preserve CNPG max_connections headroom.
		poolCfg.MaxConns = 4
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s3Conc := cfg.S3Concurrency
	if s3Conc <= 0 {
		s3Conc = 32
	}
	return &PGMinIOStore{
		pool:          pool,
		prefix:        prefix,
		blobs:         cfg.Blobs,
		s3Concurrency: s3Conc,
		verifyHashes:  cfg.VerifyHashes,
	}, nil
}

// Close releases the underlying PostgreSQL connection pool.
func (s *PGMinIOStore) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// ProjectFormat returns the registered object_format ("sha1" or "sha256") for projectID.
func (s *PGMinIOStore) ProjectFormat(ctx context.Context, projectID string) (string, error) {
	var format string
	err := s.pool.QueryRow(ctx,
		fmt.Sprintf("SELECT object_format FROM %sprojects WHERE project_id = $1", s.prefix),
		projectID,
	).Scan(&format)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fmt.Errorf("project %q not found in %sprojects", projectID, s.prefix)
		}
		return "", fmt.Errorf("query %sprojects: %w", s.prefix, err)
	}
	return strings.ToLower(strings.TrimSpace(format)), nil
}

// DiscoverRefs reads cc_repos, cc_op_heads, cc_operations, and cc_views to resolve
// Git ref -> commit SHA-1 mappings for the requested project/repo/branch.
func (s *PGMinIOStore) DiscoverRefs(ctx context.Context, projectID, repoID, branch string, allBookmarks, syncHeads bool) (map[string]gitobj.OID, error) {
	type repoRec struct {
		repoID  string
		repoKey []byte
	}

	var repos []repoRec
	if strings.TrimSpace(repoID) != "" {
		var key []byte
		err := s.pool.QueryRow(ctx,
			fmt.Sprintf("SELECT repo_key FROM %srepos WHERE project_id = $1 AND repo_id = $2", s.prefix),
			projectID, repoID,
		).Scan(&key)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// Fall back to computed repo_key in case ops were written without a cc_repos row.
				key = gitobj.ComputeRepoKey(repoID)
			} else {
				return nil, fmt.Errorf("query %srepos: %w", s.prefix, err)
			}
		}
		repos = append(repos, repoRec{repoID: repoID, repoKey: key})
	} else {
		rows, err := s.pool.Query(ctx,
			fmt.Sprintf("SELECT repo_id, repo_key FROM %srepos WHERE project_id = $1 ORDER BY repo_id ASC", s.prefix),
			projectID,
		)
		if err != nil {
			return nil, fmt.Errorf("list %srepos: %w", s.prefix, err)
		}
		for rows.Next() {
			var r repoRec
			if err := rows.Scan(&r.repoID, &r.repoKey); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan %srepos: %w", s.prefix, err)
			}
			repos = append(repos, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("iterate %srepos: %w", s.prefix, err)
		}
		rows.Close()
	}

	wantBookmark := strings.TrimSpace(branch)
	wantBookmark = strings.TrimPrefix(wantBookmark, "refs/heads/")

	refs := make(map[string]gitobj.OID)
	headOIDs := make(map[gitobj.OID]struct{})

	for _, rec := range repos {
		opHeadRows, err := s.pool.Query(ctx,
			fmt.Sprintf("SELECT op_id FROM %sop_heads WHERE repo_key = $1 ORDER BY op_id ASC", s.prefix),
			rec.repoKey,
		)
		if err != nil {
			return nil, fmt.Errorf("query %sop_heads for %q: %w", s.prefix, rec.repoID, err)
		}
		var opIDs [][]byte
		for opHeadRows.Next() {
			var opID []byte
			if err := opHeadRows.Scan(&opID); err != nil {
				opHeadRows.Close()
				return nil, fmt.Errorf("scan %sop_heads: %w", s.prefix, err)
			}
			opIDs = append(opIDs, opID)
		}
		if err := opHeadRows.Err(); err != nil {
			opHeadRows.Close()
			return nil, fmt.Errorf("iterate %sop_heads: %w", s.prefix, err)
		}
		opHeadRows.Close()

		for _, opID := range opIDs {
			var opData []byte
			err := s.pool.QueryRow(ctx,
				fmt.Sprintf("SELECT data FROM %soperations WHERE repo_key = $1 AND op_id = $2", s.prefix),
				rec.repoKey, opID,
			).Scan(&opData)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return nil, fmt.Errorf("query %soperations %x: %w", s.prefix, opID, err)
			}
			op, err := wireproto.DecodeOperation(opData)
			if err != nil {
				return nil, fmt.Errorf("decode operation %x: %w", opID, err)
			}
			if len(op.ViewID) == 0 {
				continue
			}

			var viewData []byte
			err = s.pool.QueryRow(ctx,
				fmt.Sprintf("SELECT data FROM %sviews WHERE view_id = $1", s.prefix),
				op.ViewID,
			).Scan(&viewData)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return nil, fmt.Errorf("query %sviews %x: %w", s.prefix, op.ViewID, err)
			}
			view, err := wireproto.DecodeView(viewData)
			if err != nil {
				return nil, fmt.Errorf("decode view %x: %w", op.ViewID, err)
			}

			bmNames := make([]string, 0, len(view.LocalBookmarks))
			for name := range view.LocalBookmarks {
				bmNames = append(bmNames, name)
			}
			slices.Sort(bmNames)
			for _, name := range bmNames {
				rt := view.LocalBookmarks[name]
				if len(rt.Removes) != 0 || len(rt.Adds) != 1 {
					continue
				}
				oid, oidErr := gitobj.OIDFromBytes(rt.Adds[0])
				if oidErr != nil || oid.IsZero() {
					continue
				}
				if wantBookmark != "" && !allBookmarks && name != wantBookmark {
					continue
				}
				refs["refs/heads/"+name] = oid
			}

			for _, rawHead := range view.HeadIDs {
				oid, oidErr := gitobj.OIDFromBytes(rawHead)
				if oidErr == nil && !oid.IsZero() {
					headOIDs[oid] = struct{}{}
				}
			}
		}
	}

	if syncHeads || (len(refs) == 0 && wantBookmark == "") {
		for oid := range headOIDs {
			refs["refs/jj/heads/"+oid.Hex()] = oid
		}
	}

	if wantBookmark != "" && len(refs) == 0 {
		// If a single head exists in the view and no bookmark was set, fail closed unless explicit.
		return nil, fmt.Errorf("bookmark %q not found in %sop_heads/%sviews for project=%q repo=%q",
			wantBookmark, s.prefix, s.prefix, projectID, repoID)
	}

	// Fallback for directly bulk-ingested cc_objects without op_heads/views when no specific branch was requested.
	if len(refs) == 0 && wantBookmark == "" {
		tips, err := s.discoverTipCommits(ctx, projectID)
		if err != nil {
			return nil, err
		}
		if len(tips) == 1 {
			refs["refs/heads/main"] = tips[0]
		} else {
			for _, tip := range tips {
				refs["refs/jj/heads/"+tip.Hex()] = tip
			}
		}
	}

	return refs, nil
}

func (s *PGMinIOStore) discoverTipCommits(ctx context.Context, projectID string) ([]gitobj.OID, error) {
	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(
			"SELECT o.object_id FROM %sobjects o "+
				"WHERE o.project_id = $1 AND o.kind = 'commit' "+
				"AND NOT EXISTS (SELECT 1 FROM %scommit_parents p WHERE p.project_id = $1 AND p.parent_commit_id = o.object_id) "+
				"ORDER BY o.object_id ASC LIMIT 10000",
			s.prefix, s.prefix,
		),
		projectID,
	)
	if err != nil {
		return nil, fmt.Errorf("discover tip commits: %w", err)
	}
	defer rows.Close()

	var tips []gitobj.OID
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan tip commit: %w", err)
		}
		oid, err := gitobj.OIDFromBytes(raw)
		if err != nil || oid.IsZero() {
			continue
		}
		tips = append(tips, oid)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tip commits: %w", err)
	}
	return tips, nil
}

type pendingRow struct {
	oid         gitobj.OID
	kind        string
	objType     gitobj.ObjectType
	hasGitBytes bool
	gitBytes    []byte
	blobKey     string
	sizeBytes   int64
}

// GetObjectsBatch loads the requested object_ids for projectID from cc_objects and
// fetches any spilled blob_key payloads concurrently from MinIO/S3.
func (s *PGMinIOStore) GetObjectsBatch(ctx context.Context, projectID string, oids []gitobj.OID) ([]RawObject, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	idParams := make([][]byte, len(oids))
	for i, oid := range oids {
		b := make([]byte, 20)
		copy(b, oid[:])
		idParams[i] = b
	}

	rows, err := s.pool.Query(ctx,
		fmt.Sprintf(
			"SELECT object_id, kind, git_bytes IS NOT NULL, COALESCE(git_bytes, ''::bytea), COALESCE(blob_key, ''), size_bytes "+
				"FROM %sobjects WHERE project_id = $1 AND object_id = ANY($2::bytea[])",
			s.prefix,
		),
		projectID, idParams,
	)
	if err != nil {
		return nil, fmt.Errorf("query %sobjects batch (%d): %w", s.prefix, len(oids), err)
	}
	defer rows.Close()

	pending, err := scanPendingRows(rows)
	if err != nil {
		return nil, err
	}
	return s.materializePendingRows(ctx, pending)
}

// StreamAllObjects streams every object in cc_objects for projectID using primary-key
// keyset pagination on (project_id, object_id) and invokes fn per batch.
func (s *PGMinIOStore) StreamAllObjects(ctx context.Context, projectID string, batchSize int, fn func([]RawObject) error) error {
	if batchSize <= 0 {
		batchSize = 2000
	}
	var lastID []byte
	for {
		var (
			rows pgx.Rows
			err  error
		)
		if lastID == nil {
			rows, err = s.pool.Query(ctx,
				fmt.Sprintf(
					"SELECT object_id, kind, git_bytes IS NOT NULL, COALESCE(git_bytes, ''::bytea), COALESCE(blob_key, ''), size_bytes "+
						"FROM %sobjects WHERE project_id = $1 ORDER BY object_id ASC LIMIT $2",
					s.prefix,
				),
				projectID, batchSize,
			)
		} else {
			rows, err = s.pool.Query(ctx,
				fmt.Sprintf(
					"SELECT object_id, kind, git_bytes IS NOT NULL, COALESCE(git_bytes, ''::bytea), COALESCE(blob_key, ''), size_bytes "+
						"FROM %sobjects WHERE project_id = $1 AND object_id > $2 ORDER BY object_id ASC LIMIT $3",
					s.prefix,
				),
				projectID, lastID, batchSize,
			)
		}
		if err != nil {
			return fmt.Errorf("scan %sobjects page: %w", s.prefix, err)
		}
		pending, scanErr := scanPendingRows(rows)
		rows.Close()
		if scanErr != nil {
			return scanErr
		}
		if len(pending) == 0 {
			return nil
		}
		nextLast := make([]byte, 20)
		copy(nextLast, pending[len(pending)-1].oid[:])
		lastID = nextLast

		objs, matErr := s.materializePendingRows(ctx, pending)
		if matErr != nil {
			return matErr
		}
		if err := fn(objs); err != nil {
			return err
		}
		if len(pending) < batchSize {
			return nil
		}
	}
}

func scanPendingRows(rows pgx.Rows) ([]pendingRow, error) {
	var pending []pendingRow
	for rows.Next() {
		var (
			rawOID      []byte
			kind        string
			hasGitBytes bool
			gitBytes    []byte
			blobKey     string
			sizeBytes   int64
		)
		if err := rows.Scan(&rawOID, &kind, &hasGitBytes, &gitBytes, &blobKey, &sizeBytes); err != nil {
			return nil, fmt.Errorf("scan cc_objects row: %w", err)
		}
		oid, err := gitobj.OIDFromBytes(rawOID)
		if err != nil {
			return nil, fmt.Errorf("invalid cc_objects object_id %x: %w", rawOID, err)
		}
		objType, err := gitobj.CCKindToGitType(kind)
		if err != nil {
			return nil, fmt.Errorf("object %s: %w", oid.Hex(), err)
		}
		pending = append(pending, pendingRow{
			oid:         oid,
			kind:        kind,
			objType:     objType,
			hasGitBytes: hasGitBytes,
			gitBytes:    gitBytes,
			blobKey:     blobKey,
			sizeBytes:   sizeBytes,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate cc_objects rows: %w", err)
	}
	return pending, nil
}

func (s *PGMinIOStore) materializePendingRows(ctx context.Context, pending []pendingRow) ([]RawObject, error) {
	out := make([]RawObject, len(pending))
	var spillIdx []int

	for i := range pending {
		r := &pending[i]
		switch {
		case r.hasGitBytes && r.blobKey != "":
			return nil, fmt.Errorf("corrupt cc_objects row %s: both git_bytes and blob_key %q set", r.oid.Hex(), r.blobKey)
		case r.hasGitBytes:
			if err := validateObjectPayload(r.oid, r.objType, r.kind, r.gitBytes, r.sizeBytes, s.verifyHashes); err != nil {
				return nil, err
			}
			out[i] = RawObject{
				OID:       r.oid,
				Type:      r.objType,
				CCKind:    r.kind,
				Body:      r.gitBytes,
				SizeBytes: r.sizeBytes,
				Spilled:   false,
			}
		case r.blobKey != "":
			if s.blobs == nil {
				return nil, fmt.Errorf("offloaded object %s has blob_key %q but minio/s3 client is not configured", r.oid.Hex(), r.blobKey)
			}
			spillIdx = append(spillIdx, i)
		default:
			return nil, fmt.Errorf("corrupt cc_objects row %s (%s): neither git_bytes nor blob_key set", r.oid.Hex(), r.kind)
		}
	}

	if len(spillIdx) == 0 {
		return out, nil
	}

	workers := min(s.s3Concurrency, len(spillIdx))
	if workers < 1 {
		workers = 1
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(spillIdx))
	for _, idx := range spillIdx {
		jobs <- idx
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				r := &pending[idx]
				data, err := s.blobs.Fetch(ctx, r.blobKey)
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("fetch spilled object %s (%s): %w", r.oid.Hex(), r.blobKey, err)
						cancel()
					}
					errMu.Unlock()
					return
				}
				if err := validateObjectPayload(r.oid, r.objType, r.kind, data, r.sizeBytes, s.verifyHashes); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					errMu.Unlock()
					return
				}
				out[idx] = RawObject{
					OID:       r.oid,
					Type:      r.objType,
					CCKind:    r.kind,
					Body:      data,
					SizeBytes: r.sizeBytes,
					Spilled:   true,
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

func validateObjectPayload(oid gitobj.OID, objType gitobj.ObjectType, kind string, payload []byte, sizeBytes int64, verifyHash bool) error {
	if int64(len(payload)) != sizeBytes {
		return fmt.Errorf("object %s (%s) size_bytes=%d != payload len=%d", oid.Hex(), kind, sizeBytes, len(payload))
	}
	if verifyHash {
		computed := gitobj.HashObject(objType, payload)
		if computed != oid {
			return fmt.Errorf("object %s (%s) sha1 mismatch: recomputed %s", oid.Hex(), kind, computed.Hex())
		}
	}
	return nil
}
