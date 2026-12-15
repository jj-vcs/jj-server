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

//! Ignore rules keeping VCS internals and local build outputs in the local upper dir
//! and out of the write journal / `WriteChanges` uploads.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use ignore::gitignore::{Gitignore, GitignoreBuilder};
use parking_lot::Mutex;

/// Default build/cache ignore patterns that remain strictly local in the upper dir.
pub const DEFAULT_IGNORE_PATTERNS: &[&str] = &[
    "__pycache__/",
    "*.pyc",
    "*.pyo",
    ".pytest_cache/",
    ".mypy_cache/",
    ".ruff_cache/",
    "bazel-*",
];

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

struct CachedMatcher {
    gitignore_stamp: Option<FileStamp>,
    jjignore_stamp: Option<FileStamp>,
    extra_base_rules: Option<String>,
    extra_base_rules_hash: u64,
    matcher: Gitignore,
}

/// Evaluates whether a repository-relative path should be kept purely local in the upper dir
/// (excluded from the write journal and `WriteChanges` RPCs).
pub struct IgnoreFilter {
    upper_dir: PathBuf,
    static_patterns: Vec<String>,
    state: Mutex<CachedMatcher>,
}

impl IgnoreFilter {
    pub fn new(upper_dir: PathBuf, custom_patterns: Vec<String>, use_defaults: bool) -> Self {
        let mut static_patterns = Vec::new();
        if use_defaults {
            static_patterns.extend(DEFAULT_IGNORE_PATTERNS.iter().map(|s| (*s).to_string()));
        }
        static_patterns.extend(custom_patterns);
        let matcher = build_gitignore(&upper_dir, &static_patterns, None, None, None);
        Self {
            upper_dir,
            static_patterns,
            state: Mutex::new(CachedMatcher {
                gitignore_stamp: None,
                jjignore_stamp: None,
                extra_base_rules: None,
                extra_base_rules_hash: 0,
                matcher,
            }),
        }
    }

    /// Returns `true` if `rel_path` (slash-separated, no leading `/`) must stay local and
    /// never enter the write journal or `WriteChanges` stream.
    ///
    /// Never performs any network I/O; checks only static/CLI patterns and local upper-dir
    /// `.gitignore` / `.jjignore` files (plus any cached base ignore contents passed via
    /// `update_cached_base_rules`).
    pub fn is_ignored(&self, rel_path: &str, is_dir: bool) -> bool {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() {
            return false;
        }
        // Always ignore VCS metadata directories and anything underneath them.
        for seg in trimmed.split('/') {
            if seg == ".git" || seg == ".jj" {
                return true;
            }
        }

        let gi_path = self.upper_dir.join(".gitignore");
        let ji_path = self.upper_dir.join(".jjignore");
        let gi_stamp = file_stamp(&gi_path);
        let ji_stamp = file_stamp(&ji_path);

        let mut guard = self.state.lock();
        if guard.gitignore_stamp != gi_stamp || guard.jjignore_stamp != ji_stamp {
            let gi_text = fs::read_to_string(&gi_path).ok();
            let ji_text = fs::read_to_string(&ji_path).ok();
            guard.matcher = build_gitignore(
                &self.upper_dir,
                &self.static_patterns,
                gi_text.as_deref(),
                ji_text.as_deref(),
                guard.extra_base_rules.as_deref(),
            );
            guard.gitignore_stamp = gi_stamp;
            guard.jjignore_stamp = ji_stamp;
        }

        // Check both the path itself and all ancestor directories so files inside an ignored
        // directory (e.g. `__pycache__/mod.cpython-311.pyc` or `bazel-bin/app`) are ignored.
        if guard.matcher.matched_path_or_any_parents(trimmed, is_dir).is_ignore() {
            return true;
        }
        false
    }

    /// Incorporates already-fetched `.gitignore` / `.jjignore` text (e.g. when a user opened
    /// `.gitignore` from base) without triggering any new RPCs.
    pub fn update_cached_base_rules(&self, base_rules: &str) {
        let hash = fnv1a_hash(base_rules.as_bytes());
        let mut guard = self.state.lock();
        if guard.extra_base_rules_hash == hash {
            return;
        }
        let gi_text = fs::read_to_string(self.upper_dir.join(".gitignore")).ok();
        let ji_text = fs::read_to_string(self.upper_dir.join(".jjignore")).ok();
        guard.extra_base_rules = Some(base_rules.to_string());
        guard.matcher = build_gitignore(
            &self.upper_dir,
            &self.static_patterns,
            gi_text.as_deref(),
            ji_text.as_deref(),
            guard.extra_base_rules.as_deref(),
        );
        guard.extra_base_rules_hash = hash;
    }
}

fn file_stamp(path: &Path) -> Option<FileStamp> {
    let md = fs::metadata(path).ok()?;
    if !md.is_file() {
        return None;
    }
    Some(FileStamp { len: md.len(), modified: md.modified().ok() })
}

fn fnv1a_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn build_gitignore(
    root: &Path,
    static_patterns: &[String],
    upper_gitignore: Option<&str>,
    upper_jjignore: Option<&str>,
    base_rules: Option<&str>,
) -> Gitignore {
    let mut builder = GitignoreBuilder::new(root);
    for pat in static_patterns {
        let _ = builder.add_line(None, pat);
    }
    if let Some(rules) = base_rules {
        for line in rules.lines() {
            let _ = builder.add_line(None, line);
        }
    }
    if let Some(rules) = upper_gitignore {
        for line in rules.lines() {
            let _ = builder.add_line(None, line);
        }
    }
    if let Some(rules) = upper_jjignore {
        for line in rules.lines() {
            let _ = builder.add_line(None, line);
        }
    }
    builder.build().unwrap_or_else(|_| Gitignore::empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_and_custom_ignore_rules_filter_build_outputs_and_vcs_dirs() {
        let tmp = tempfile::Builder::new().prefix("jj-vfs-ign-").tempdir().unwrap();
        let filter = IgnoreFilter::new(
            tmp.path().to_path_buf(),
            vec!["dist/".to_string(), "*.log".to_string()],
            true,
        );

        assert!(filter.is_ignored(".git/HEAD", false));
        assert!(filter.is_ignored(".jj/repo/store", false));
        assert!(filter.is_ignored("pkg/__pycache__/mod.cpython-311.pyc", false));
        assert!(filter.is_ignored(".pytest_cache/v/cache/lastfailed", false));
        assert!(filter.is_ignored("bazel-out/k8-fastbuild/bin/app", false));
        assert!(filter.is_ignored("dist/bundle.js", false));
        assert!(filter.is_ignored("debug.log", false));

        assert!(!filter.is_ignored("src/main.rs", false));
        assert!(!filter.is_ignored("shop/core/core.py", false));

        // Dynamic .gitignore and .jjignore written into upper_dir take effect immediately.
        fs::write(tmp.path().join(".gitignore"), "generated/\n*.tmp\n").unwrap();
        assert!(filter.is_ignored("generated/schema.pb.rs", false));
        assert!(filter.is_ignored("scratch.tmp", false));
        assert!(!filter.is_ignored("README.md", false));

        fs::write(tmp.path().join(".jjignore"), "local-only.txt\n").unwrap();
        assert!(filter.is_ignored("local-only.txt", false));
    }
}
