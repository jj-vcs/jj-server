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

//! Pure-Rust FUSE 7.31 kernel ABI wire protocol (zero `libfuse` C dependency).
//!
//! All struct layouts match Linux `include/uapi/linux/fuse.h` and the live gVisor
//! (`ateworker-gvisor` `release-20261102.0`) ABI verified in Phase 0.

use std::mem::size_of;
use std::slice;

pub const FUSE_KERNEL_VERSION: u32 = 7;
pub const FUSE_KERNEL_MINOR_VERSION: u32 = 31;
pub const FUSE_ROOT_ID: u64 = 1;

pub const FUSE_MAX_WRITE: u32 = 131_072;
pub const FUSE_READ_BUF_SIZE: usize = 262_144;

// FUSE request opcodes
pub const FUSE_LOOKUP: u32 = 1;
pub const FUSE_FORGET: u32 = 2;
pub const FUSE_GETATTR: u32 = 3;
pub const FUSE_SETATTR: u32 = 4;
pub const FUSE_READLINK: u32 = 5;
pub const FUSE_SYMLINK: u32 = 6;
pub const FUSE_MKNOD: u32 = 8;
pub const FUSE_MKDIR: u32 = 9;
pub const FUSE_UNLINK: u32 = 10;
pub const FUSE_RMDIR: u32 = 11;
pub const FUSE_RENAME: u32 = 12;
pub const FUSE_LINK: u32 = 13;
pub const FUSE_OPEN: u32 = 14;
pub const FUSE_READ: u32 = 15;
pub const FUSE_WRITE: u32 = 16;
pub const FUSE_STATFS: u32 = 17;
pub const FUSE_RELEASE: u32 = 18;
pub const FUSE_FSYNC: u32 = 20;
pub const FUSE_SETXATTR: u32 = 21;
pub const FUSE_GETXATTR: u32 = 22;
pub const FUSE_LISTXATTR: u32 = 23;
pub const FUSE_REMOVEXATTR: u32 = 24;
pub const FUSE_FLUSH: u32 = 25;
pub const FUSE_INIT: u32 = 26;
pub const FUSE_OPENDIR: u32 = 27;
pub const FUSE_READDIR: u32 = 28;
pub const FUSE_RELEASEDIR: u32 = 29;
pub const FUSE_FSYNCDIR: u32 = 30;
pub const FUSE_ACCESS: u32 = 34;
pub const FUSE_CREATE: u32 = 35;
pub const FUSE_INTERRUPT: u32 = 36;
pub const FUSE_DESTROY: u32 = 38;
pub const FUSE_BATCH_FORGET: u32 = 42;
pub const FUSE_FALLOCATE: u32 = 43;
pub const FUSE_READDIRPLUS: u32 = 44;
pub const FUSE_RENAME2: u32 = 45;
pub const FUSE_LSEEK: u32 = 46;

// FUSE_INIT feature negotiation flags (Linux include/uapi/linux/fuse.h).
pub const FUSE_ASYNC_READ: u32 = 1 << 0;
pub const FUSE_DO_READDIRPLUS: u32 = 1 << 13;
pub const FUSE_READDIRPLUS_AUTO: u32 = 1 << 14;
pub const FUSE_PARALLEL_DIROPS: u32 = 1 << 18;
pub const FUSE_MAX_PAGES: u32 = 1 << 22;
pub const FUSE_CACHE_SYMLINKS: u32 = 1 << 23;

// FUSE_OPEN response flags.
pub const FOPEN_KEEP_CACHE: u32 = 1 << 1;

// FUSE notify codes (sent with unique == 0 in FuseOutHeader.error)
pub const FUSE_NOTIFY_INVAL_INODE: i32 = -2;
pub const FUSE_NOTIFY_INVAL_ENTRY: i32 = -3;

// FATTR_* valid bitmask flags for FUSE_SETATTR
pub const FATTR_MODE: u32 = 1 << 0;
pub const FATTR_UID: u32 = 1 << 1;
pub const FATTR_GID: u32 = 1 << 2;
pub const FATTR_SIZE: u32 = 1 << 3;
pub const FATTR_ATIME: u32 = 1 << 4;
pub const FATTR_MTIME: u32 = 1 << 5;
pub const FATTR_FH: u32 = 1 << 6;
pub const FATTR_ATIME_NOW: u32 = 1 << 7;
pub const FATTR_MTIME_NOW: u32 = 1 << 8;

// RENAME2 flags
pub const RENAME_NOREPLACE: u32 = 1 << 0;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInHeader {
    pub len: u32,
    pub opcode: u32,
    pub unique: u64,
    pub nodeid: u64,
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOutHeader {
    pub len: u32,
    pub error: i32,
    pub unique: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInitIn {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInitOut {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
    pub max_background: u16,
    pub congestion_threshold: u16,
    pub max_write: u32,
    pub time_gran: u32,
    pub max_pages: u16,
    pub map_alignment: u16,
    pub unused: [u32; 8],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseAttr {
    pub ino: u64,
    pub size: u64,
    pub blocks: u64,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub ctimensec: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseAttrOut {
    pub attr_valid: u64,
    pub attr_valid_nsec: u32,
    pub dummy: u32,
    pub attr: FuseAttr,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseEntryOut {
    pub nodeid: u64,
    pub generation: u64,
    pub entry_valid: u64,
    pub attr_valid: u64,
    pub entry_valid_nsec: u32,
    pub attr_valid_nsec: u32,
    pub attr: FuseAttr,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOpenIn {
    pub flags: u32,
    pub unused: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOpenOut {
    pub fh: u64,
    pub open_flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseCreateIn {
    pub flags: u32,
    pub mode: u32,
    pub umask: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseCreateOut {
    pub entry: FuseEntryOut,
    pub open: FuseOpenOut,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseReadIn {
    pub fh: u64,
    pub offset: u64,
    pub size: u32,
    pub read_flags: u32,
    pub lock_owner: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseWriteIn {
    pub fh: u64,
    pub offset: u64,
    pub size: u32,
    pub write_flags: u32,
    pub lock_owner: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseWriteOut {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseReleaseIn {
    pub fh: u64,
    pub flags: u32,
    pub release_flags: u32,
    pub lock_owner: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFsyncIn {
    pub fh: u64,
    pub fsync_flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseMkdirIn {
    pub mode: u32,
    pub umask: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseMknodIn {
    pub mode: u32,
    pub rdev: u32,
    pub umask: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseRenameIn {
    pub newdir: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseRename2In {
    pub newdir: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLinkIn {
    pub oldnodeid: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseSetattrIn {
    pub valid: u32,
    pub padding: u32,
    pub fh: u64,
    pub size: u64,
    pub lock_owner: u64,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub ctimensec: u32,
    pub mode: u32,
    pub unused4: u32,
    pub uid: u32,
    pub gid: u32,
    pub unused5: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseKstatfs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
    pub padding: u32,
    pub spare: [u32; 6],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseDirent {
    pub ino: u64,
    pub off: u64,
    pub namelen: u32,
    pub r#type: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseDirentPlus {
    pub entry_out: FuseEntryOut,
    pub dirent: FuseDirent,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFallocateIn {
    pub fh: u64,
    pub offset: u64,
    pub length: u64,
    pub mode: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseGetxattrIn {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseGetxattrOut {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseNotifyInvalInodeOut {
    pub ino: u64,
    pub off: i64,
    pub len: i64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseNotifyInvalEntryOut {
    pub parent: u64,
    pub namelen: u32,
    pub flags: u32,
}

// Compile-time ABI size assertions matching Linux/gVisor kernel headers.
const _: () = assert!(size_of::<FuseInHeader>() == 40);
const _: () = assert!(size_of::<FuseOutHeader>() == 16);
const _: () = assert!(size_of::<FuseInitIn>() == 16);
const _: () = assert!(size_of::<FuseInitOut>() == 64);
const _: () = assert!(size_of::<FuseAttr>() == 88);
const _: () = assert!(size_of::<FuseAttrOut>() == 104);
const _: () = assert!(size_of::<FuseEntryOut>() == 128);
const _: () = assert!(size_of::<FuseOpenIn>() == 8);
const _: () = assert!(size_of::<FuseOpenOut>() == 16);
const _: () = assert!(size_of::<FuseCreateIn>() == 16);
const _: () = assert!(size_of::<FuseCreateOut>() == 144);
const _: () = assert!(size_of::<FuseReadIn>() == 40);
const _: () = assert!(size_of::<FuseWriteIn>() == 40);
const _: () = assert!(size_of::<FuseWriteOut>() == 8);
const _: () = assert!(size_of::<FuseReleaseIn>() == 24);
const _: () = assert!(size_of::<FuseFsyncIn>() == 16);
const _: () = assert!(size_of::<FuseMkdirIn>() == 8);
const _: () = assert!(size_of::<FuseMknodIn>() == 16);
const _: () = assert!(size_of::<FuseRenameIn>() == 8);
const _: () = assert!(size_of::<FuseRename2In>() == 16);
const _: () = assert!(size_of::<FuseLinkIn>() == 8);
const _: () = assert!(size_of::<FuseSetattrIn>() == 88);
const _: () = assert!(size_of::<FuseKstatfs>() == 80);
const _: () = assert!(size_of::<FuseDirent>() == 24);
const _: () = assert!(size_of::<FuseDirentPlus>() == 152);
const _: () = assert!(size_of::<FuseFallocateIn>() == 32);
const _: () = assert!(size_of::<FuseGetxattrIn>() == 8);
const _: () = assert!(size_of::<FuseGetxattrOut>() == 8);
const _: () = assert!(size_of::<FuseNotifyInvalInodeOut>() == 24);
const _: () = assert!(size_of::<FuseNotifyInvalEntryOut>() == 16);

/// Reads a `#[repr(C)] Copy` struct safely from the start of `bytes` using unaligned copy.
pub fn read_struct<T: Copy>(bytes: &[u8]) -> Option<T> {
    if bytes.len() < size_of::<T>() {
        return None;
    }
    Some(unsafe { std::ptr::read_unaligned(bytes.as_ptr() as *const T) })
}

/// Views a `#[repr(C)] Copy` struct as raw wire bytes.
pub fn as_bytes<T: Copy>(val: &T) -> &[u8] {
    unsafe { slice::from_raw_parts((val as *const T) as *const u8, size_of::<T>()) }
}

/// Parses a NUL-terminated UTF-8 string from `bytes`, returning `(str, remaining_after_nul)`.
pub fn parse_cstr_utf8(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let nul_pos = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    let s = std::str::from_utf8(&bytes[..nul_pos]).ok()?;
    let rest = if nul_pos < bytes.len() { &bytes[nul_pos + 1..] } else { &[] };
    Some((s, rest))
}

/// Encodes a complete FUSE reply message (`FuseOutHeader` + optional `payload`).
pub fn encode_reply(unique: u64, error: i32, payload: &[u8]) -> Vec<u8> {
    let total_len = size_of::<FuseOutHeader>() + payload.len();
    let hdr = FuseOutHeader { len: total_len as u32, error, unique };
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(as_bytes(&hdr));
    out.extend_from_slice(payload);
    out
}

/// Encodes a `FUSE_NOTIFY_INVAL_INODE` kernel cache invalidation packet (`unique == 0`).
pub fn encode_notify_inval_inode(ino: u64, off: i64, len: i64) -> Vec<u8> {
    let body = FuseNotifyInvalInodeOut { ino, off, len };
    encode_reply(0, FUSE_NOTIFY_INVAL_INODE, as_bytes(&body))
}

/// Encodes a `FUSE_NOTIFY_INVAL_ENTRY` kernel dentry invalidation packet (`unique == 0`).
pub fn encode_notify_inval_entry(parent: u64, name: &str) -> Vec<u8> {
    let name_bytes = name.as_bytes();
    let hdr_body = FuseNotifyInvalEntryOut { parent, namelen: name_bytes.len() as u32, flags: 0 };
    let mut payload =
        Vec::with_capacity(size_of::<FuseNotifyInvalEntryOut>() + name_bytes.len() + 1);
    payload.extend_from_slice(as_bytes(&hdr_body));
    payload.extend_from_slice(name_bytes);
    payload.push(0);
    encode_reply(0, FUSE_NOTIFY_INVAL_ENTRY, &payload)
}

/// Computes the 8-byte aligned record length for a `FUSE_READDIR` entry.
pub fn dirent_record_len(name_len: usize) -> usize {
    (size_of::<FuseDirent>() + name_len + 7) & !7usize
}

/// Appends one aligned `FuseDirent` entry into `buf` if it fits within `max_bytes`.
/// Returns `true` if appended, `false` if buffer capacity would be exceeded.
pub fn append_dirent(
    buf: &mut Vec<u8>,
    max_bytes: usize,
    ino: u64,
    off: u64,
    dtype: u32,
    name: &str,
) -> bool {
    let name_bytes = name.as_bytes();
    let rec_len = dirent_record_len(name_bytes.len());
    if buf.len() + rec_len > max_bytes {
        return false;
    }
    let de = FuseDirent { ino, off, namelen: name_bytes.len() as u32, r#type: dtype };
    let start = buf.len();
    buf.extend_from_slice(as_bytes(&de));
    buf.extend_from_slice(name_bytes);
    let pad = rec_len - (buf.len() - start);
    buf.resize(buf.len() + pad, 0);
    true
}

/// Computes the 8-byte aligned record length for a `FUSE_READDIRPLUS` entry.
pub fn direntplus_record_len(name_len: usize) -> usize {
    (size_of::<FuseDirentPlus>() + name_len + 7) & !7usize
}

/// Appends one aligned `FuseDirentPlus` entry into `buf` if it fits within `max_bytes`.
/// Returns `true` if appended, `false` if buffer capacity would be exceeded.
pub fn append_direntplus(
    buf: &mut Vec<u8>,
    max_bytes: usize,
    entry_out: FuseEntryOut,
    ino: u64,
    off: u64,
    dtype: u32,
    name: &str,
) -> bool {
    let name_bytes = name.as_bytes();
    let rec_len = direntplus_record_len(name_bytes.len());
    if buf.len() + rec_len > max_bytes {
        return false;
    }
    let dep = FuseDirentPlus {
        entry_out,
        dirent: FuseDirent { ino, off, namelen: name_bytes.len() as u32, r#type: dtype },
    };
    let start = buf.len();
    buf.extend_from_slice(as_bytes(&dep));
    buf.extend_from_slice(name_bytes);
    let pad = rec_len - (buf.len() - start);
    buf.resize(buf.len() + pad, 0);
    true
}

/// Converts a POSIX `st_mode` file type mask to `DT_*` directory entry type.
pub fn mode_to_dtype(mode: u32) -> u32 {
    match mode & libc::S_IFMT {
        libc::S_IFREG => libc::DT_REG as u32,
        libc::S_IFDIR => libc::DT_DIR as u32,
        libc::S_IFLNK => libc::DT_LNK as u32,
        libc::S_IFCHR => libc::DT_CHR as u32,
        libc::S_IFBLK => libc::DT_BLK as u32,
        libc::S_IFIFO => libc::DT_FIFO as u32,
        libc::S_IFSOCK => libc::DT_SOCK as u32,
        _ => libc::DT_UNKNOWN as u32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_reply_and_parse_cstr_roundtrip() {
        let reply = encode_reply(42, 0, b"abc");
        let hdr: FuseOutHeader = read_struct(&reply).unwrap();
        assert_eq!(hdr.len as usize, size_of::<FuseOutHeader>() + 3);
        assert_eq!(hdr.error, 0);
        assert_eq!(hdr.unique, 42);
        assert_eq!(&reply[size_of::<FuseOutHeader>()..], b"abc");

        let (first, rest) = parse_cstr_utf8(b"foo\0bar\0").unwrap();
        assert_eq!(first, "foo");
        let (second, tail) = parse_cstr_utf8(rest).unwrap();
        assert_eq!(second, "bar");
        assert!(tail.is_empty());
    }

    #[test]
    fn append_dirent_aligns_to_8_bytes_and_respects_limit() {
        let mut buf = Vec::new();
        assert!(append_dirent(&mut buf, 128, 2, 1, libc::DT_REG as u32, "a"));
        assert_eq!(buf.len(), 32);
        assert!(append_dirent(&mut buf, 128, 3, 2, libc::DT_DIR as u32, "subdir"));
        assert_eq!(buf.len(), 64);
        assert!(!append_dirent(&mut buf, 64, 4, 3, libc::DT_REG as u32, "more"));
    }

    #[test]
    fn append_direntplus_aligns_to_8_bytes_and_respects_limit() {
        let mut buf = Vec::new();
        let entry = FuseEntryOut {
            nodeid: 7,
            generation: 1,
            entry_valid: 60,
            attr_valid: 60,
            ..Default::default()
        };
        assert!(append_direntplus(&mut buf, 400, entry, 7, 1, libc::DT_REG as u32, "a"));
        assert_eq!(buf.len(), 160);
        let parsed: FuseDirentPlus = read_struct(&buf).unwrap();
        assert_eq!(parsed.entry_out.nodeid, 7);
        assert_eq!(parsed.entry_out.entry_valid, 60);
        assert_eq!(parsed.dirent.ino, 7);
        assert_eq!(parsed.dirent.namelen, 1);
        assert!(!append_direntplus(&mut buf, 200, entry, 8, 2, libc::DT_DIR as u32, "subdir"));
    }

    #[test]
    fn notify_inval_packets_use_unique_zero() {
        let inv_ino = encode_notify_inval_inode(7, 0, 0);
        let hdr: FuseOutHeader = read_struct(&inv_ino).unwrap();
        assert_eq!(hdr.unique, 0);
        assert_eq!(hdr.error, FUSE_NOTIFY_INVAL_INODE);
        assert_eq!(
            hdr.len as usize,
            size_of::<FuseOutHeader>() + size_of::<FuseNotifyInvalInodeOut>()
        );

        let inv_ent = encode_notify_inval_entry(1, "README.md");
        let ehdr: FuseOutHeader = read_struct(&inv_ent).unwrap();
        assert_eq!(ehdr.unique, 0);
        assert_eq!(ehdr.error, FUSE_NOTIFY_INVAL_ENTRY);
        assert_eq!(
            ehdr.len as usize,
            size_of::<FuseOutHeader>()
                + size_of::<FuseNotifyInvalEntryOut>()
                + "README.md".len()
                + 1
        );
    }
}
