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

//! Unprivileged user+mount namespace setup, gVisor outer KUID/KGID detection, and `/dev/fuse`
//! mount/unmount.

use std::ffi::CString;
use std::fs;
use std::io;
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

/// Controls which UID/GID values are reported in `FUSEAttr.uid`/`gid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttrIdMode {
    /// Detect gVisor vs native Linux automatically:
    /// - gVisor: report outer KUID/KGID from `/proc/self/{uid,gid}_map` (`inode.go:454` quirk)
    /// - Native Linux: report inner userns UID/GID (`fc->user_ns` translates to outer KUID)
    Auto,
    /// Always report outer KUID/KGID parsed from `/proc/self/{uid,gid}_map` (gVisor behavior).
    Outer,
    /// Always report inner userns UID/GID (standard Linux kernel behavior).
    Inner,
}

/// Identity tuple used for FUSE mount options (`inner_uid`/`inner_gid`) and `FUSEAttr`
/// (`attr_uid`/`attr_gid`).
///
/// On gVisor (`ateworker-gvisor`), `fusefs.parseOptions` maps `user_id`/`group_id` via
/// `creds.UserNamespace.MapToKUID`, whereas `inode.go:454` stores `FUSEAttr.uid`/`gid` directly
/// as outer `auth.KUID`/`KGID`. On native Linux, the kernel translates `FUSEAttr.uid`/`gid`
/// through `fc->user_ns`, so returning unmapped outer IDs turns into `nobody`/`EACCES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserNsIdentity {
    pub inner_uid: u32,
    pub inner_gid: u32,
    pub outer_kuid: u32,
    pub outer_kgid: u32,
    pub attr_uid: u32,
    pub attr_gid: u32,
    pub is_gvisor: bool,
}

/// Detects whether a `/proc/version` (or `uname` release+version) string identifies gVisor.
pub fn is_gvisor_kernel_version(version_str: &str) -> bool {
    let lower = version_str.to_ascii_lowercase();
    lower.contains("gvisor") || version_str.contains("Sun Jan 10 15:06:54 PST 2016")
}

/// Detects whether the current runtime kernel is gVisor.
pub fn detect_is_gvisor() -> bool {
    if let Ok(v) = fs::read_to_string("/proc/version") {
        if is_gvisor_kernel_version(&v) {
            return true;
        }
    }
    let mut uts: libc::utsname = unsafe { std::mem::zeroed() };
    if unsafe { libc::uname(&mut uts) } == 0 {
        let release = unsafe { std::ffi::CStr::from_ptr(uts.release.as_ptr()) }.to_string_lossy();
        let version = unsafe { std::ffi::CStr::from_ptr(uts.version.as_ptr()) }.to_string_lossy();
        return is_gvisor_kernel_version(&format!("{release} {version}"));
    }
    false
}

impl UserNsIdentity {
    pub fn with_attr_mode(mut self, mode: AttrIdMode) -> Self {
        let use_outer = match mode {
            AttrIdMode::Auto => self.is_gvisor,
            AttrIdMode::Outer => true,
            AttrIdMode::Inner => false,
        };
        if use_outer {
            self.attr_uid = self.outer_kuid;
            self.attr_gid = self.outer_kgid;
        } else {
            self.attr_uid = self.inner_uid;
            self.attr_gid = self.inner_gid;
        }
        self
    }
}

/// Parses a Linux `/proc/self/uid_map` or `/proc/self/gid_map` file to map `inner_id` to its
/// outer namespace ID. Returns `inner_id` unchanged if no mapping line covers it.
pub fn parse_outer_id_from_map(map_contents: &str, inner_id: u32) -> u32 {
    for line in map_contents.lines() {
        let mut parts = line.split_whitespace();
        let (Some(a), Some(b), Some(c)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (Ok(first_in), Ok(first_out), Ok(count)) =
            (a.parse::<u64>(), b.parse::<u64>(), c.parse::<u64>())
        else {
            continue;
        };
        let id = u64::from(inner_id);
        if id >= first_in && id < first_in.saturating_add(count) {
            return (first_out.saturating_add(id - first_in)) as u32;
        }
    }
    inner_id
}

/// Reads `/proc/self/uid_map` and `/proc/self/gid_map` to determine both inner and outer IDs.
pub fn detect_identity() -> UserNsIdentity {
    let inner_uid = unsafe { libc::getuid() };
    let inner_gid = unsafe { libc::getgid() };
    let outer_kuid = fs::read_to_string("/proc/self/uid_map")
        .map(|s| parse_outer_id_from_map(&s, inner_uid))
        .unwrap_or(inner_uid);
    let outer_kgid = fs::read_to_string("/proc/self/gid_map")
        .map(|s| parse_outer_id_from_map(&s, inner_gid))
        .unwrap_or(inner_gid);
    let is_gvisor = detect_is_gvisor();
    UserNsIdentity {
        inner_uid,
        inner_gid,
        outer_kuid,
        outer_kgid,
        attr_uid: if is_gvisor { outer_kuid } else { inner_uid },
        attr_gid: if is_gvisor { outer_kgid } else { inner_gid },
        is_gvisor,
    }
}

/// Enters a new unprivileged user + mount namespace (`CLONE_NEWUSER | CLONE_NEWNS`) mapping
/// inner UID/GID 0 to the caller's outer UID/GID without requiring `CAP_SYS_ADMIN`.
///
/// MUST be called while the process is still single-threaded (before creating a Tokio runtime),
/// because Linux and gVisor reject `unshare(CLONE_NEWUSER)` with `EINVAL` in multi-threaded
/// processes.
pub fn enter_user_and_mount_ns() -> Result<UserNsIdentity> {
    let pre = detect_identity();
    let outer_uid = pre.inner_uid;
    let outer_gid = pre.inner_gid;
    // Preserve outermost KUID/KGID if already nested inside a user namespace.
    let outermost_kuid = pre.outer_kuid;
    let outermost_kgid = pre.outer_kgid;

    let rc = unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        bail!("unshare(CLONE_NEWUSER | CLONE_NEWNS) failed: {err}");
    }

    // Kernel requires writing "deny" to /proc/self/setgroups before writing gid_map
    // as an unprivileged user (ignore ENOENT on kernels lacking setgroups).
    if let Err(e) = fs::write("/proc/self/setgroups", b"deny") {
        if e.kind() != io::ErrorKind::NotFound && e.kind() != io::ErrorKind::PermissionDenied {
            return Err(e).context("write /proc/self/setgroups");
        }
    }

    fs::write("/proc/self/uid_map", format!("0 {outer_uid} 1\n"))
        .with_context(|| format!("write /proc/self/uid_map (0 -> {outer_uid})"))?;
    fs::write("/proc/self/gid_map", format!("0 {outer_gid} 1\n"))
        .with_context(|| format!("write /proc/self/gid_map (0 -> {outer_gid})"))?;

    let post = detect_identity();
    let resolved_outer_kuid =
        if outer_uid != outermost_kuid { outermost_kuid } else { post.outer_kuid };
    let resolved_outer_kgid =
        if outer_gid != outermost_kgid { outermost_kgid } else { post.outer_kgid };
    let is_gvisor = post.is_gvisor;
    Ok(UserNsIdentity {
        inner_uid: post.inner_uid,
        inner_gid: post.inner_gid,
        outer_kuid: resolved_outer_kuid,
        outer_kgid: resolved_outer_kgid,
        attr_uid: if is_gvisor { resolved_outer_kuid } else { post.inner_uid },
        attr_gid: if is_gvisor { resolved_outer_kgid } else { post.inner_gid },
        is_gvisor,
    })
}

/// Opens `/dev/fuse` with `O_RDWR | O_CLOEXEC` and mounts a FUSE filesystem onto `mountpoint`.
/// Returns `(OwnedFd, mount_syscall_duration)`.
pub fn mount_fuse(
    mountpoint: &Path,
    fs_name: &str,
    identity: UserNsIdentity,
) -> Result<(OwnedFd, Duration)> {
    fs::create_dir_all(mountpoint)
        .with_context(|| format!("create mountpoint {}", mountpoint.display()))?;
    let canonical = fs::canonicalize(mountpoint)
        .with_context(|| format!("canonicalize mountpoint {}", mountpoint.display()))?;

    let dev_path = CString::new("/dev/fuse").expect("static cstr");
    let raw_fd = unsafe { libc::open(dev_path.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if raw_fd < 0 {
        let err = io::Error::last_os_error();
        bail!("open(/dev/fuse) failed: {err}");
    }
    let fuse_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

    let source = CString::new(fs_name).context("fs_name contains interior NUL")?;
    let target =
        CString::new(canonical.as_os_str().as_bytes()).context("mountpoint contains NUL")?;
    let fstype = CString::new("fuse").expect("static cstr");
    let opts = CString::new(format!(
        "fd={raw_fd},rootmode=40000,user_id={},group_id={}",
        identity.inner_uid, identity.inner_gid
    ))
    .expect("mount options cstr");

    let t0 = Instant::now();
    let rc = unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            fstype.as_ptr(),
            0,
            opts.as_ptr() as *const libc::c_void,
        )
    };
    let elapsed = t0.elapsed();
    if rc != 0 {
        let err = io::Error::last_os_error();
        bail!(
            "mount(fuse, {}, opts={:?}) failed: {err}",
            canonical.display(),
            opts.to_string_lossy()
        );
    }

    Ok((fuse_fd, elapsed))
}

/// Cleanly unmounts `mountpoint` using `umount2(2)`. Retries briefly on `EBUSY` and falls back
/// to `MNT_DETACH` only if still busy so teardown never leaves a dangling mount.
pub fn unmount_fuse(mountpoint: &Path) -> Result<()> {
    let target =
        CString::new(mountpoint.as_os_str().as_bytes()).context("mountpoint contains NUL")?;
    for attempt in 0..10 {
        let rc = unsafe { libc::umount2(target.as_ptr(), 0) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINVAL) | Some(libc::ENOENT) => return Ok(()),
            Some(libc::EBUSY) if attempt < 9 => {
                thread::sleep(Duration::from_millis(20));
            }
            Some(libc::EBUSY) => {
                let detach_rc = unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) };
                if detach_rc == 0 {
                    return Ok(());
                }
                let detach_err = io::Error::last_os_error();
                if matches!(detach_err.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOENT)) {
                    return Ok(());
                }
                bail!(
                    "umount2({}, MNT_DETACH) failed after EBUSY: {detach_err}",
                    mountpoint.display()
                );
            }
            _ => bail!("umount2({}) failed: {err}", mountpoint.display()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_outer_id_maps_single_and_range_entries() {
        let gvisor_map = "         0       1000          1\n";
        assert_eq!(parse_outer_id_from_map(gvisor_map, 0), 1000);
        assert_eq!(parse_outer_id_from_map(gvisor_map, 1), 1);

        let multi_map = "0 100000 65536\n65536 200000 100\n";
        assert_eq!(parse_outer_id_from_map(multi_map, 0), 100000);
        assert_eq!(parse_outer_id_from_map(multi_map, 42), 100042);
        assert_eq!(parse_outer_id_from_map(multi_map, 65540), 200004);
        assert_eq!(parse_outer_id_from_map(multi_map, 99999), 99999);

        let identity_map = "0 0 4294967295\n";
        assert_eq!(parse_outer_id_from_map(identity_map, 1000), 1000);
    }

    #[test]
    fn gvisor_detection_selects_outer_kuid_and_linux_selects_inner_uid() {
        assert!(is_gvisor_kernel_version(
            "Linux version 4.19.0-gvisor #1 SMP Sun Jan 10 15:06:54 PST 2016"
        ));
        assert!(is_gvisor_kernel_version("4.4.0 #1 SMP Sun Jan 10 15:06:54 PST 2016"));
        assert!(!is_gvisor_kernel_version(
            "Linux version 7.1.6-1rodete1-amd64 #1 SMP PREEMPT_DYNAMIC Debian 7.1.6"
        ));

        let gvisor_id = UserNsIdentity {
            inner_uid: 0,
            inner_gid: 0,
            outer_kuid: 1000,
            outer_kgid: 1000,
            attr_uid: 0,
            attr_gid: 0,
            is_gvisor: true,
        }
        .with_attr_mode(AttrIdMode::Auto);
        assert_eq!((gvisor_id.attr_uid, gvisor_id.attr_gid), (1000, 1000));

        let linux_id = UserNsIdentity {
            inner_uid: 0,
            inner_gid: 0,
            outer_kuid: 1000,
            outer_kgid: 1000,
            attr_uid: 1000,
            attr_gid: 1000,
            is_gvisor: false,
        }
        .with_attr_mode(AttrIdMode::Auto);
        assert_eq!((linux_id.attr_uid, linux_id.attr_gid), (0, 0));
    }
}
