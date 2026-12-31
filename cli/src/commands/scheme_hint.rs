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

//! A hint for a server that moved between plaintext and TLS.
//!
//! After such a move every command in an existing checkout fails with a protocol error that does
//! not say why, because the checkout still names the old scheme. The error itself is no safe
//! sign: through jj-server-daemon only its text arrives. So when a command failed to talk to its
//! server, this opens one more connection to it, sends no credential, and looks at how the server
//! answers.

use std::io::{Read as _, Write as _};
use std::net::{TcpStream, ToSocketAddrs as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use jj_server_lib::util::JjServerConfig;

/// Bounds each step of the probe: connecting to one address, and the wait for the answer.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Where the running command got its server's address from.
#[derive(Clone)]
enum Address {
    /// The command line.
    Argument(String),
    /// The checkout that holds this directory.
    Checkout(PathBuf),
}

/// Set before a command runs and read when it fails; one command runs in a process.
static ADDRESS: Mutex<Option<Address>> = Mutex::new(None);

fn set(address: Address) {
    *ADDRESS.lock().unwrap_or_else(|e| e.into_inner()) = Some(address);
}

/// The command works on the checkout that holds `dir`.
pub(crate) fn command_runs_in(dir: &Path) {
    set(Address::Checkout(dir.to_path_buf()));
}

/// The command names its server itself, and the checkout it runs in does not matter.
pub(crate) fn command_names_server(url: &str) {
    set(Address::Argument(url.to_string()));
}

/// The hint for a command that failed with `err`, if its server speaks the other scheme.
pub(crate) fn for_error(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    if !jj_server_lib::util::is_transport_failure_deep(err) {
        return None;
    }
    let address = ADDRESS.lock().unwrap_or_else(|e| e.into_inner()).clone()?;
    let (url, place) = match address {
        Address::Argument(url) => (url, "the server address".to_string()),
        Address::Checkout(dir) => {
            let config = dir
                .ancestors()
                .map(|dir| dir.join(".jj").join("repo"))
                .find(|repo| repo.exists())
                .and_then(|repo| JjServerConfig::resolve_config_path(&repo))?;
            let url = JjServerConfig::load_from_store(config.parent()?)
                .ok()?
                .server_url;
            (url, format!("`server_url` in {}", config.display()))
        }
    };
    hint(&url, &place)
}

fn hint(url: &str, place: &str) -> Option<String> {
    let (scheme, rest) = url.trim().split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let (names_tls, default_port) = match scheme.to_ascii_lowercase().as_str() {
        "https" => (true, 443),
        "http" => (false, 80),
        _ => return None,
    };
    match (names_tls, answers_with_tls(authority, default_port)?) {
        (false, true) => Some(format!(
            "The server at {authority} uses TLS. Change {place} to https://{authority}."
        )),
        // Never plain advice to switch: whoever sits between user and server can cause this.
        (true, false) => Some(format!(
            "The server at {authority} answers without TLS. Ask who runs it before you change \
             {place} to http://{authority}: without TLS, others on the network can read your \
             login token and your code."
        )),
        _ => None,
    }
}

/// Whether the server speaks TLS, from its answer to the start of a plaintext HTTP/2 connection:
/// a TLS server sends an alert, an HTTP/2 server its SETTINGS. `None` when it can't be reached or
/// answers something else.
fn answers_with_tls(authority: &str, default_port: u16) -> Option<bool> {
    let has_port = authority
        .rsplit_once(':')
        .is_some_and(|(_, port)| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()));
    let addrs = if has_port {
        authority.to_socket_addrs()
    } else {
        format!("{authority}:{default_port}").to_socket_addrs()
    };
    // Two addresses are enough for a host with an IPv4 and an IPv6 one, and bound the wait.
    let mut stream = addrs
        .ok()?
        .take(2)
        .find_map(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).ok())?;
    stream.set_read_timeout(Some(PROBE_TIMEOUT)).ok()?;
    stream.set_write_timeout(Some(PROBE_TIMEOUT)).ok()?;
    // The connection preface and an empty SETTINGS frame.
    stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .ok()?;
    let mut head = [0; 5];
    let mut read = 0;
    while read < head.len() {
        match stream.read(&mut head[read..]) {
            Ok(0) | Err(_) => return None,
            Ok(n) => read += n,
        }
    }
    match head {
        // A TLS alert record.
        [0x15, 0x03, ..] => Some(true),
        // A SETTINGS frame: three bytes of length, then its type.
        [_, _, _, 0x04, 0x00] => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_that_says_nothing_known_gives_no_hint() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 64]);
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n");
        });
        assert_eq!(answers_with_tls(&addr, 80), None);
        server.join().unwrap();
        // Nobody listens any more.
        assert_eq!(answers_with_tls(&addr, 80), None);
    }
}
