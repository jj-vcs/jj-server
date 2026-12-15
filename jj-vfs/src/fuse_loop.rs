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

//! Pure-Rust `/dev/fuse` poll loop with gVisor-safe shutdown pipe + `SIGTERM` wakeup,
//! inline synchronous local/write ops (zero network I/O), and async Tokio dispatch for
//! lazy `ReadTree`/`ReadBlob` cache misses.

use std::ffi::CString;
use std::fs;
use std::io;
use std::mem::size_of;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::oneshot;
use tracing::{debug, warn};

use crate::fuse_proto::{
    append_dirent, append_direntplus, as_bytes, encode_reply, parse_cstr_utf8, read_struct,
    FuseAttrOut, FuseCreateIn, FuseCreateOut, FuseEntryOut, FuseFallocateIn, FuseFsyncIn,
    FuseGetxattrIn, FuseGetxattrOut, FuseInHeader, FuseInitIn, FuseInitOut, FuseKstatfs,
    FuseLinkIn, FuseMkdirIn, FuseMknodIn, FuseOpenIn, FuseOpenOut, FuseReadIn, FuseReleaseIn,
    FuseRename2In, FuseRenameIn, FuseSetattrIn, FuseWriteIn, FuseWriteOut, FATTR_ATIME,
    FATTR_ATIME_NOW, FATTR_MODE, FATTR_MTIME, FATTR_MTIME_NOW, FATTR_SIZE, FOPEN_KEEP_CACHE,
    FUSE_ACCESS, FUSE_ASYNC_READ, FUSE_BATCH_FORGET, FUSE_CREATE, FUSE_DESTROY,
    FUSE_DO_READDIRPLUS, FUSE_FALLOCATE, FUSE_FLUSH, FUSE_FORGET, FUSE_FSYNC, FUSE_FSYNCDIR,
    FUSE_GETATTR, FUSE_GETXATTR, FUSE_INIT, FUSE_INTERRUPT, FUSE_KERNEL_MINOR_VERSION,
    FUSE_KERNEL_VERSION, FUSE_LINK, FUSE_LISTXATTR, FUSE_LOOKUP, FUSE_LSEEK, FUSE_MAX_PAGES,
    FUSE_MAX_WRITE, FUSE_MKDIR, FUSE_MKNOD, FUSE_OPEN, FUSE_OPENDIR, FUSE_PARALLEL_DIROPS,
    FUSE_READ, FUSE_READDIR, FUSE_READDIRPLUS, FUSE_READDIRPLUS_AUTO, FUSE_READLINK,
    FUSE_READ_BUF_SIZE, FUSE_RELEASE, FUSE_RELEASEDIR, FUSE_REMOVEXATTR, FUSE_RENAME, FUSE_RENAME2,
    FUSE_RMDIR, FUSE_SETATTR, FUSE_SETXATTR, FUSE_STATFS, FUSE_SYMLINK, FUSE_UNLINK, FUSE_WRITE,
    RENAME_NOREPLACE,
};
use crate::overlay::{
    io_to_errno, is_jj_meta_path, path_exists_nofollow, ResolvedNode, VfsOverlay,
};

/// Stable FUSE inode generation number returned in `FuseEntryOut`.
///
/// `InodeTable` allocates monotonically increasing `nodeid`s and never recycles an
/// inode number across paths or `swap_base` calls. Changing `FuseEntryOut.generation`
/// for an existing `nodeid` tells Linux/gVisor FUSE that the inode was replaced, which
/// causes `d_revalidate` (for example on `.jj/` during atomic metadata renames right
/// after `swap_base`) to treat the live dentry as stale and fail `rename(2)` with
/// `ENOENT`. Base swaps are tracked via `overlay.generation()` (control-plane status
/// and base-node `mtime`/`ctime`), never by mutating live inode generations.
const STABLE_INODE_GENERATION: u64 = 1;

/// Thread-safe handle for writing FUSE replies and cache invalidation packets to `/dev/fuse`.
#[derive(Clone)]
pub struct FuseSender {
    fd: Arc<OwnedFd>,
}

impl FuseSender {
    pub fn new(fd: Arc<OwnedFd>) -> Self {
        Self { fd }
    }

    pub fn send_packet(&self, packet: &[u8]) {
        let rc = unsafe {
            libc::write(self.fd.as_raw_fd(), packet.as_ptr() as *const libc::c_void, packet.len())
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            // ENOENT / ENODEV / EINVAL on notify or post-umount writes are expected and benign.
            debug!(error = %err, len = packet.len(), "write(/dev/fuse) returned error");
        }
    }

    pub fn send_reply(&self, unique: u64, error: i32, payload: &[u8]) {
        let packet = encode_reply(unique, error, payload);
        self.send_packet(&packet);
    }

    pub fn send_errno(&self, unique: u64, errno: i32) {
        self.send_reply(unique, -errno.abs(), &[]);
    }

    pub fn send_notify_packets(&self, packets: &[Vec<u8>]) {
        for pkt in packets {
            self.send_packet(pkt);
        }
    }
}

/// Pipe-backed shutdown handle so the `/dev/fuse` `poll(2)` loop wakes instantaneously on
/// `unmount` / `SIGTERM` even on gVisor where `umount` does not wake blocking `read(/dev/fuse)`.
#[derive(Clone)]
pub struct FuseShutdownHandle {
    stopped: Arc<AtomicBool>,
    pipe_wr: Arc<OwnedFd>,
}

impl FuseShutdownHandle {
    pub fn trigger(&self) {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            let b = [1u8];
            let _ = unsafe {
                libc::write(self.pipe_wr.as_raw_fd(), b.as_ptr() as *const libc::c_void, 1)
            };
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
}

pub fn create_shutdown_pair() -> Result<(FuseShutdownHandle, OwnedFd)> {
    let mut fds = [0i32; 2];
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if rc != 0 {
        bail!("pipe2 failed: {}", io::Error::last_os_error());
    }
    let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    let handle =
        FuseShutdownHandle { stopped: Arc::new(AtomicBool::new(false)), pipe_wr: Arc::new(wr) };
    Ok((handle, rd))
}

/// Runs the blocking `/dev/fuse` poll/read loop on a dedicated OS thread until `FUSE_DESTROY`,
/// `ENODEV`, or `shutdown` is triggered.
pub fn run_fuse_loop(
    fuse_fd: Arc<OwnedFd>,
    shutdown_rd: OwnedFd,
    shutdown_flag: Arc<AtomicBool>,
    overlay: Arc<VfsOverlay>,
    rt: TokioHandle,
    mut init_tx: Option<oneshot::Sender<Duration>>,
    t_mount_start: Instant,
) {
    let sender = FuseSender::new(fuse_fd.clone());
    let mut buf = vec![0u8; FUSE_READ_BUF_SIZE];
    let raw_fuse_fd = fuse_fd.as_raw_fd();
    let raw_shut_fd = shutdown_rd.as_raw_fd();

    while !shutdown_flag.load(Ordering::SeqCst) {
        let mut pollfds = [
            libc::pollfd { fd: raw_fuse_fd, events: libc::POLLIN, revents: 0 },
            libc::pollfd { fd: raw_shut_fd, events: libc::POLLIN, revents: 0 },
        ];

        let prc = unsafe { libc::poll(pollfds.as_mut_ptr(), 2, 250) };
        if prc < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            warn!(error = %err, "poll(/dev/fuse) failed; exiting FUSE loop");
            break;
        }
        if prc == 0 {
            continue;
        }
        if (pollfds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            break;
        }
        if (pollfds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            break;
        }
        if (pollfds[0].revents & libc::POLLIN) == 0 {
            continue;
        }

        let n =
            unsafe { libc::read(raw_fuse_fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n < 0 {
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) | Some(libc::EAGAIN) => continue,
                Some(libc::ENODEV) => break,
                _ => {
                    warn!(error = %err, "read(/dev/fuse) error; exiting FUSE loop");
                    break;
                }
            }
        }
        let n = n as usize;
        if n < size_of::<FuseInHeader>() {
            continue;
        }
        let Some(hdr) = read_struct::<FuseInHeader>(&buf[..n]) else {
            continue;
        };
        let body = &buf[size_of::<FuseInHeader>()..n];

        if dispatch_request(hdr, body, &overlay, &sender, &rt, &mut init_tx, t_mount_start) {
            break;
        }
    }
}

/// Dispatches one FUSE request. Returns `true` when `FUSE_DESTROY` signals loop exit.
fn dispatch_request(
    hdr: FuseInHeader,
    body: &[u8],
    overlay: &Arc<VfsOverlay>,
    sender: &FuseSender,
    rt: &TokioHandle,
    init_tx: &mut Option<oneshot::Sender<Duration>>,
    t_mount_start: Instant,
) -> bool {
    let ttl = overlay.ttl_sec();
    match hdr.opcode {
        FUSE_INIT => {
            let init_in = read_struct::<FuseInitIn>(body);
            let max_ra = init_in.map(|i| i.max_readahead).unwrap_or(131_072);
            let negotiated_minor = init_in
                .map(|i| i.minor.min(FUSE_KERNEL_MINOR_VERSION))
                .unwrap_or(FUSE_KERNEL_MINOR_VERSION);
            let kernel_flags = init_in.map(|i| i.flags).unwrap_or(0);
            // Advertise read/walk accelerations only when supported by the host kernel or gVisor.
            // Omit FUSE_CACHE_SYMLINKS because InodeTable preserves stable nodeids across unlink.
            let supported_flags = FUSE_ASYNC_READ
                | FUSE_DO_READDIRPLUS
                | FUSE_READDIRPLUS_AUTO
                | FUSE_PARALLEL_DIROPS
                | FUSE_MAX_PAGES;
            let negotiated_flags = kernel_flags & supported_flags;
            let out = FuseInitOut {
                major: FUSE_KERNEL_VERSION,
                minor: negotiated_minor,
                max_readahead: max_ra,
                flags: negotiated_flags,
                max_background: 64,
                congestion_threshold: 48,
                max_write: FUSE_MAX_WRITE,
                time_gran: 1,
                max_pages: 32,
                map_alignment: 0,
                unused: [0; 8],
            };
            sender.send_reply(hdr.unique, 0, as_bytes(&out));
            if let Some(tx) = init_tx.take() {
                let _ = tx.send(t_mount_start.elapsed());
            }
        }
        FUSE_DESTROY => {
            sender.send_reply(hdr.unique, 0, &[]);
            return true;
        }
        FUSE_FORGET | FUSE_BATCH_FORGET | FUSE_INTERRUPT => {}

        FUSE_GETATTR => {
            let Some(rel) = overlay.node_path(hdr.nodeid) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            if let Some(local_res) = overlay.try_resolve_local(&rel) {
                match local_res {
                    Ok(node) => {
                        let out = FuseAttrOut {
                            attr_valid: ttl,
                            attr_valid_nsec: 0,
                            dummy: 0,
                            attr: overlay.build_attr(hdr.nodeid, &node),
                        };
                        sender.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => sender.send_errno(hdr.unique, e),
                }
                return false;
            }
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.resolve_node(&rel).await {
                    Ok(node) => {
                        let out = FuseAttrOut {
                            attr_valid: ov.ttl_sec(),
                            attr_valid_nsec: 0,
                            dummy: 0,
                            attr: ov.build_attr(hdr.nodeid, &node),
                        };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_LOOKUP => {
            let Some((name, _)) = parse_cstr_utf8(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some(rel) = overlay.join_child_rel(hdr.nodeid, name) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            let lookup_gen = overlay.generation();
            if let Some(local_res) = overlay.try_resolve_local(&rel) {
                match local_res {
                    Ok(node) => {
                        let id = overlay.intern_node(&rel);
                        let out = FuseEntryOut {
                            nodeid: id,
                            generation: STABLE_INODE_GENERATION,
                            entry_valid: ttl,
                            attr_valid: ttl,
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr: overlay.build_attr(id, &node),
                        };
                        sender.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(libc::ENOENT)
                        if !is_jj_meta_path(&rel)
                            && overlay.record_negative_entry(hdr.nodeid, name, lookup_gen) =>
                    {
                        let out = FuseEntryOut {
                            nodeid: 0,
                            generation: 0,
                            entry_valid: overlay.negative_ttl_sec(),
                            attr_valid: 0,
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr: Default::default(),
                        };
                        sender.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => sender.send_errno(hdr.unique, e),
                }
                return false;
            }
            let name_owned = name.to_string();
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.resolve_child(hdr.nodeid, &name_owned, &rel).await {
                    Ok((id, node)) => {
                        let out = FuseEntryOut {
                            nodeid: id,
                            generation: STABLE_INODE_GENERATION,
                            entry_valid: ov.ttl_sec(),
                            attr_valid: ov.ttl_sec(),
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr: ov.build_attr(id, &node),
                        };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(libc::ENOENT)
                        if !is_jj_meta_path(&rel)
                            && ov.record_negative_entry(hdr.nodeid, &name_owned, lookup_gen) =>
                    {
                        let out = FuseEntryOut {
                            nodeid: 0,
                            generation: 0,
                            entry_valid: ov.negative_ttl_sec(),
                            attr_valid: 0,
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr: Default::default(),
                        };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_SETATTR => {
            let Some(inp) = read_struct::<FuseSetattrIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some(rel) = overlay.node_path(hdr.nodeid) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            let upper_full = overlay.upper_path(&rel);
            if path_exists_nofollow(&upper_full) {
                match apply_setattr_upper(overlay, hdr.nodeid, &rel, &upper_full, &inp) {
                    Ok(out) => sender.send_reply(hdr.unique, 0, as_bytes(&out)),
                    Err(e) => sender.send_errno(hdr.unique, e),
                }
                return false;
            }
            if is_jj_meta_path(&rel) {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            }
            // Base-only node: copy-up (handling base-only dirs without marking opaque, and
            // zero-fetch on truncate-to-0) on a Tokio task.
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                let needs_cow = (inp.valid & (FATTR_SIZE | FATTR_MODE)) != 0;
                if needs_cow {
                    match ov.copy_up_for_setattr(&rel, inp.valid, inp.size).await {
                        Ok(full) => match apply_setattr_upper(&ov, hdr.nodeid, &rel, &full, &inp) {
                            Ok(out) => tx.send_reply(hdr.unique, 0, as_bytes(&out)),
                            Err(e) => tx.send_errno(hdr.unique, e),
                        },
                        Err(e) => tx.send_errno(hdr.unique, e),
                    }
                } else {
                    match ov.resolve_node(&rel).await {
                        Ok(node) => {
                            let out = FuseAttrOut {
                                attr_valid: ov.ttl_sec(),
                                attr_valid_nsec: 0,
                                dummy: 0,
                                attr: ov.build_attr(hdr.nodeid, &node),
                            };
                            tx.send_reply(hdr.unique, 0, as_bytes(&out));
                        }
                        Err(e) => tx.send_errno(hdr.unique, e),
                    }
                }
            });
        }

        FUSE_READLINK => {
            let Some(rel) = overlay.node_path(hdr.nodeid) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            let upper_full = overlay.upper_path(&rel);
            if fs::symlink_metadata(&upper_full).is_ok() {
                match fs::read_link(&upper_full) {
                    Ok(target) => sender.send_reply(hdr.unique, 0, target.as_os_str().as_bytes()),
                    Err(e) => sender.send_errno(hdr.unique, io_to_errno(e)),
                }
                return false;
            }
            if is_jj_meta_path(&rel) {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            }
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.resolve_node(&rel).await {
                    Ok(ResolvedNode::ConflictSymlink { target }) => {
                        tx.send_reply(hdr.unique, 0, target.as_bytes());
                    }
                    Ok(ResolvedNode::Base(ent))
                        if ent.kind == jjserver_proto::jjserver::v1::TreeEntryKind::Symlink =>
                    {
                        tx.send_reply(hdr.unique, 0, ent.symlink_target.as_bytes());
                    }
                    Ok(ResolvedNode::Upper { full_path, .. }) => match fs::read_link(&full_path) {
                        Ok(target) => tx.send_reply(hdr.unique, 0, target.as_os_str().as_bytes()),
                        Err(e) => tx.send_errno(hdr.unique, io_to_errno(e)),
                    },
                    Ok(_) => tx.send_errno(hdr.unique, libc::EINVAL),
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_SYMLINK => {
            let Some((name, rest)) = parse_cstr_utf8(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((target, _)) = parse_cstr_utf8(rest) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.symlink(hdr.nodeid, name, target) {
                Ok((id, attr)) => {
                    let out = FuseEntryOut {
                        nodeid: id,
                        generation: STABLE_INODE_GENERATION,
                        entry_valid: ttl,
                        attr_valid: ttl,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr,
                    };
                    sender.send_reply(hdr.unique, 0, as_bytes(&out));
                }
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_MKDIR => {
            let Some(inp) = read_struct::<FuseMkdirIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((name, _)) = parse_cstr_utf8(&body[size_of::<FuseMkdirIn>()..]) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.mkdir(hdr.nodeid, name, inp.mode) {
                Ok((id, attr)) => {
                    let out = FuseEntryOut {
                        nodeid: id,
                        generation: STABLE_INODE_GENERATION,
                        entry_valid: ttl,
                        attr_valid: ttl,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr,
                    };
                    sender.send_reply(hdr.unique, 0, as_bytes(&out));
                }
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_MKNOD => {
            let Some(inp) = read_struct::<FuseMknodIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((name, _)) = parse_cstr_utf8(&body[size_of::<FuseMknodIn>()..]) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.mknod_file(hdr.nodeid, name, inp.mode) {
                Ok((id, attr)) => {
                    let out = FuseEntryOut {
                        nodeid: id,
                        generation: STABLE_INODE_GENERATION,
                        entry_valid: ttl,
                        attr_valid: ttl,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr,
                    };
                    sender.send_reply(hdr.unique, 0, as_bytes(&out));
                }
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_CREATE => {
            let Some(inp) = read_struct::<FuseCreateIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((name, _)) = parse_cstr_utf8(&body[size_of::<FuseCreateIn>()..]) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.create_file(hdr.nodeid, name, inp.flags, inp.mode) {
                Ok((id, attr, fh)) => {
                    let out = FuseCreateOut {
                        entry: FuseEntryOut {
                            nodeid: id,
                            generation: STABLE_INODE_GENERATION,
                            entry_valid: ttl,
                            attr_valid: ttl,
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr,
                        },
                        open: FuseOpenOut { fh, open_flags: 0, padding: 0 },
                    };
                    sender.send_reply(hdr.unique, 0, as_bytes(&out));
                }
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_UNLINK => {
            let Some((name, _)) = parse_cstr_utf8(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.unlink(hdr.nodeid, name) {
                Ok(()) => sender.send_reply(hdr.unique, 0, &[]),
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_RMDIR => {
            let Some((name, _)) = parse_cstr_utf8(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let name = name.to_string();
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.rmdir(hdr.nodeid, &name).await {
                    Ok(()) => tx.send_reply(hdr.unique, 0, &[]),
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_RENAME => {
            let Some(inp) = read_struct::<FuseRenameIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let rest = &body[size_of::<FuseRenameIn>()..];
            let Some((old_name, rest2)) = parse_cstr_utf8(rest) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((new_name, _)) = parse_cstr_utf8(rest2) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let old_name = old_name.to_string();
            let new_name = new_name.to_string();
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.rename(hdr.nodeid, &old_name, inp.newdir, &new_name, false).await {
                    Ok(()) => tx.send_reply(hdr.unique, 0, &[]),
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_RENAME2 => {
            let Some(inp) = read_struct::<FuseRename2In>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            if (inp.flags & !RENAME_NOREPLACE) != 0 {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            }
            let rest = &body[size_of::<FuseRename2In>()..];
            let Some((old_name, rest2)) = parse_cstr_utf8(rest) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((new_name, _)) = parse_cstr_utf8(rest2) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let old_name = old_name.to_string();
            let new_name = new_name.to_string();
            let noreplace = (inp.flags & RENAME_NOREPLACE) != 0;
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.rename(hdr.nodeid, &old_name, inp.newdir, &new_name, noreplace).await {
                    Ok(()) => tx.send_reply(hdr.unique, 0, &[]),
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_LINK => {
            let Some(inp) = read_struct::<FuseLinkIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some((name, _)) = parse_cstr_utf8(&body[size_of::<FuseLinkIn>()..]) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let name_owned = name.to_string();
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.hard_link(inp.oldnodeid, hdr.nodeid, &name_owned).await {
                    Ok((id, attr)) => {
                        let out = FuseEntryOut {
                            nodeid: id,
                            generation: STABLE_INODE_GENERATION,
                            entry_valid: ov.ttl_sec(),
                            attr_valid: ov.ttl_sec(),
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr,
                        };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_OPEN => {
            let Some(inp) = read_struct::<FuseOpenIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some(rel) = overlay.node_path(hdr.nodeid) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            let ov = overlay.clone();
            let tx = sender.clone();
            rt.spawn(async move {
                match ov.open_file(&rel, inp.flags).await {
                    Ok(fh) => {
                        let open_flags = if ov.should_keep_cache_on_open(hdr.nodeid, fh) {
                            FOPEN_KEEP_CACHE
                        } else {
                            0
                        };
                        let out = FuseOpenOut { fh, open_flags, padding: 0 };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_READ => {
            let Some(inp) = read_struct::<FuseReadIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let sz = inp.size.min(FUSE_MAX_WRITE);
            match overlay.read_fh(inp.fh, inp.offset, sz) {
                Ok(data) => sender.send_reply(hdr.unique, 0, &data),
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_WRITE => {
            let Some(inp) = read_struct::<FuseWriteIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let payload_start = size_of::<FuseWriteIn>();
            let avail = body.len().saturating_sub(payload_start);
            let to_write = (inp.size as usize).min(avail);
            let payload = &body[payload_start..payload_start + to_write];
            // Strictly local upper_dir pwrite + journal record (ZERO network calls!).
            match overlay.write_fh(inp.fh, inp.offset, payload) {
                Ok(written) => {
                    let out = FuseWriteOut { size: written, padding: 0 };
                    sender.send_reply(hdr.unique, 0, as_bytes(&out));
                }
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_FSYNC => {
            let Some(inp) = read_struct::<FuseFsyncIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.fsync_fh(inp.fh, (inp.fsync_flags & 1) != 0) {
                Ok(()) => sender.send_reply(hdr.unique, 0, &[]),
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_FALLOCATE => {
            let Some(inp) = read_struct::<FuseFallocateIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            match overlay.fallocate_fh(inp.fh, inp.mode as i32, inp.offset, inp.length) {
                Ok(()) => sender.send_reply(hdr.unique, 0, &[]),
                Err(e) => sender.send_errno(hdr.unique, e),
            }
        }

        FUSE_RELEASE => {
            if let Some(inp) = read_struct::<FuseReleaseIn>(body) {
                overlay.release_fh(inp.fh);
            }
            sender.send_reply(hdr.unique, 0, &[]);
        }

        FUSE_FLUSH | FUSE_FSYNCDIR | FUSE_ACCESS => {
            sender.send_reply(hdr.unique, 0, &[]);
        }

        FUSE_OPENDIR => {
            let Some(rel) = overlay.node_path(hdr.nodeid) else {
                sender.send_errno(hdr.unique, libc::ENOENT);
                return false;
            };
            let ov = overlay.clone();
            let tx = sender.clone();
            let rt_prefetch = rt.clone();
            rt.spawn(async move {
                match ov.read_dir_entries(hdr.nodeid, &rel).await {
                    Ok(items) => {
                        ov.prefetch_child_trees(&items, &rt_prefetch);
                        let dh = ov.alloc_dh(items);
                        let out = FuseOpenOut { fh: dh, open_flags: 0, padding: 0 };
                        tx.send_reply(hdr.unique, 0, as_bytes(&out));
                    }
                    Err(e) => tx.send_errno(hdr.unique, e),
                }
            });
        }

        FUSE_READDIR => {
            let Some(inp) = read_struct::<FuseReadIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some(items) = overlay.get_dh(inp.fh) else {
                sender.send_errno(hdr.unique, libc::EBADF);
                return false;
            };
            let max_sz = (inp.size as usize).min(FUSE_MAX_WRITE as usize);
            let mut out_buf = Vec::with_capacity(max_sz.min(4096));
            let start = inp.offset as usize;
            for (idx, item) in items.iter().enumerate().skip(start) {
                if !append_dirent(
                    &mut out_buf,
                    max_sz,
                    item.ino,
                    (idx + 1) as u64,
                    item.dtype,
                    &item.name,
                ) {
                    break;
                }
            }
            sender.send_reply(hdr.unique, 0, &out_buf);
        }

        FUSE_READDIRPLUS => {
            let Some(inp) = read_struct::<FuseReadIn>(body) else {
                sender.send_errno(hdr.unique, libc::EINVAL);
                return false;
            };
            let Some(items) = overlay.get_dh(inp.fh) else {
                sender.send_errno(hdr.unique, libc::EBADF);
                return false;
            };
            let max_sz = (inp.size as usize).min(FUSE_MAX_WRITE as usize);
            let mut out_buf = Vec::with_capacity(max_sz.min(16384));
            let start = inp.offset as usize;
            for (idx, item) in items.iter().enumerate().skip(start) {
                // Linux/gVisor FUSE requires nodeid == 0 on `.` and `..` so dentry lookup
                // refcounts are not incremented for self/parent entries.
                let entry_out = match item.attr {
                    Some(attr) if item.name != "." && item.name != ".." => FuseEntryOut {
                        nodeid: item.ino,
                        generation: STABLE_INODE_GENERATION,
                        entry_valid: ttl,
                        attr_valid: ttl,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr,
                    },
                    _ => FuseEntryOut::default(),
                };
                if !append_direntplus(
                    &mut out_buf,
                    max_sz,
                    entry_out,
                    item.ino,
                    (idx + 1) as u64,
                    item.dtype,
                    &item.name,
                ) {
                    break;
                }
            }
            sender.send_reply(hdr.unique, 0, &out_buf);
        }

        FUSE_RELEASEDIR => {
            if let Some(inp) = read_struct::<FuseReleaseIn>(body) {
                overlay.free_dh(inp.fh);
            }
            sender.send_reply(hdr.unique, 0, &[]);
        }

        FUSE_STATFS => {
            let path_c = CString::new(overlay.upper_dir().as_os_str().as_bytes())
                .unwrap_or_else(|_| CString::new("/").unwrap());
            let mut sf: libc::statfs = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::statfs(path_c.as_ptr(), &mut sf) };
            if rc != 0 {
                sender.send_errno(hdr.unique, io_to_errno(io::Error::last_os_error()));
            } else {
                let out = FuseKstatfs {
                    blocks: sf.f_blocks as u64,
                    bfree: sf.f_bfree as u64,
                    bavail: sf.f_bavail as u64,
                    files: sf.f_files as u64,
                    ffree: sf.f_ffree as u64,
                    bsize: sf.f_bsize as u32,
                    namelen: sf.f_namelen as u32,
                    frsize: sf.f_frsize as u32,
                    padding: 0,
                    spare: [0; 6],
                };
                sender.send_reply(hdr.unique, 0, as_bytes(&out));
            }
        }

        // Phase 0 gVisor overlayfs compatibility: return 0-byte xattr list (NOT ENODATA).
        FUSE_LISTXATTR => {
            let req_sz = read_struct::<FuseGetxattrIn>(body).map(|g| g.size).unwrap_or(0);
            if req_sz == 0 {
                let out = FuseGetxattrOut { size: 0, padding: 0 };
                sender.send_reply(hdr.unique, 0, as_bytes(&out));
            } else {
                sender.send_reply(hdr.unique, 0, &[]);
            }
        }
        FUSE_GETXATTR => sender.send_errno(hdr.unique, libc::ENODATA),
        FUSE_SETXATTR | FUSE_REMOVEXATTR => sender.send_errno(hdr.unique, libc::EOPNOTSUPP),
        FUSE_LSEEK => sender.send_errno(hdr.unique, libc::ENOSYS),
        _ => sender.send_errno(hdr.unique, libc::ENOSYS),
    }
    false
}

fn apply_setattr_upper(
    overlay: &VfsOverlay,
    nodeid: u64,
    rel: &str,
    full: &std::path::Path,
    inp: &FuseSetattrIn,
) -> Result<FuseAttrOut, i32> {
    let mut mutated_content_or_mode = false;
    if (inp.valid & FATTR_SIZE) != 0 {
        let f = fs::OpenOptions::new().write(true).open(full).map_err(io_to_errno)?;
        f.set_len(inp.size).map_err(io_to_errno)?;
        mutated_content_or_mode = true;
    }
    if (inp.valid & FATTR_MODE) != 0 {
        fs::set_permissions(full, fs::Permissions::from_mode(inp.mode & 0o7777))
            .map_err(io_to_errno)?;
        mutated_content_or_mode = true;
    }
    if (inp.valid & (FATTR_ATIME | FATTR_MTIME | FATTR_ATIME_NOW | FATTR_MTIME_NOW)) != 0 {
        let times = [
            libc::timespec {
                tv_sec: if (inp.valid & FATTR_ATIME) != 0 { inp.atime as _ } else { 0 },
                tv_nsec: if (inp.valid & FATTR_ATIME_NOW) != 0 {
                    libc::UTIME_NOW
                } else if (inp.valid & FATTR_ATIME) != 0 {
                    inp.atimensec as libc::c_long
                } else {
                    libc::UTIME_OMIT
                },
            },
            libc::timespec {
                tv_sec: if (inp.valid & FATTR_MTIME) != 0 { inp.mtime as _ } else { 0 },
                tv_nsec: if (inp.valid & FATTR_MTIME_NOW) != 0 {
                    libc::UTIME_NOW
                } else if (inp.valid & FATTR_MTIME) != 0 {
                    inp.mtimensec as libc::c_long
                } else {
                    libc::UTIME_OMIT
                },
            },
        ];
        if let Ok(cpath) = CString::new(full.as_os_str().as_bytes()) {
            let _ = unsafe {
                libc::utimensat(
                    libc::AT_FDCWD,
                    cpath.as_ptr(),
                    times.as_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
        }
    }

    let meta = fs::symlink_metadata(full).map_err(io_to_errno)?;
    if mutated_content_or_mode && !meta.is_dir() {
        overlay.record_mutation_if_tracked(rel, false);
    }
    Ok(FuseAttrOut {
        attr_valid: overlay.ttl_sec(),
        attr_valid_nsec: 0,
        dummy: 0,
        attr: overlay
            .build_attr(nodeid, &ResolvedNode::Upper { full_path: full.to_path_buf(), meta }),
    })
}
