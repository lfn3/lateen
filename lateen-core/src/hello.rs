//! The peer check: before any batch, each side of a connection sends a
//! [`Hello`] naming its protocol version, its format and, for formats whose
//! bytes depend on it, its byte order, with how often it sends a heartbeat
//! and how long it waits for the other side. A side whose peer's hello
//! doesn't match its own refuses the connection.
//!
//! It checks only what can never be compatible. Whether two versions of a
//! message agree is not checked: peers with the same format and byte order
//! connect whatever their messages look like. Nor is the network: a liveness
//! timeout only just longer than the peer's heartbeat interval passes, but
//! should also cover a round trip (see [`Hello::check`]).

use crate::Format;
use std::fmt;
use std::time::Duration;
use thiserror::Error;

/// The order of the bytes in a multi-byte value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ByteOrder {
    Little,
    Big,
}

impl ByteOrder {
    /// The byte order of the machine this was built for.
    pub const NATIVE: Self = if cfg!(target_endian = "little") {
        Self::Little
    } else {
        Self::Big
    };
}

impl fmt::Display for ByteOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Little => "little-endian",
            Self::Big => "big-endian",
        })
    }
}

/// What a [`Format`] is on the wire: peers connect only if theirs are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FormatId {
    /// Names the encoding. Give an encoding that can't read the old one's
    /// bytes a new name.
    pub name: &'static str,
    /// The byte order the format's bytes are in, if they depend on the
    /// machine's.
    pub byte_order: Option<ByteOrder>,
}

impl FormatId {
    /// A format whose bytes are the same on every machine.
    pub const fn portable(name: &'static str) -> Self {
        Self {
            name,
            byte_order: None,
        }
    }

    /// A format whose bytes are in the machine's byte order.
    pub const fn native(name: &'static str) -> Self {
        Self {
            name,
            byte_order: Some(ByteOrder::NATIVE),
        }
    }
}

/// What this side of a connection sends before anything else: a hello of
/// this [`VERSION`]. See the [byte layout](crate::frame#byte-layout).
///
/// What the peer sent is a [`PeerHello`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    pub format: String,
    pub byte_order: Option<ByteOrder>,
    /// How long this side goes without sending before it sends a heartbeat,
    /// if it sends them. Carried in whole milliseconds, rounded up.
    pub heartbeat_interval: Option<Duration>,
    /// How long this side waits for something to arrive before giving the
    /// connection up, if it ever does. Carried in whole milliseconds, rounded
    /// down.
    pub liveness_timeout: Option<Duration>,
}

/// The first bytes of every hello.
pub const MAGIC: [u8; 4] = *b"LATN";

/// The version of the protocol: the hello and the batches after it.
pub const VERSION: u16 = 2;

impl Hello {
    /// The hello of a peer using format `F` that sends no heartbeats and
    /// never gives a connection up.
    pub fn of<F: Format>() -> Self {
        Self {
            format: F::ID.name.to_owned(),
            byte_order: F::ID.byte_order,
            heartbeat_interval: None,
            liveness_timeout: None,
        }
    }

    /// This hello, with this side's heartbeat interval and liveness timeout.
    pub fn with_liveness(
        self,
        heartbeat_interval: Option<Duration>,
        liveness_timeout: Option<Duration>,
    ) -> Self {
        Self {
            heartbeat_interval,
            liveness_timeout,
            ..self
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = header(VERSION, self.byte_order, 8 + self.format.len());
        // Only this version's hello has the durations: a peer of another
        // version reads the rest as the format's name, then refuses the
        // version.
        bytes.extend_from_slice(&interval_millis(self.heartbeat_interval).to_le_bytes());
        bytes.extend_from_slice(&timeout_millis(self.liveness_timeout).to_le_bytes());
        bytes.extend_from_slice(self.format.as_bytes());
        bytes
    }

    /// Checks that a peer whose hello is `theirs` can talk to one whose
    /// hello is this.
    ///
    /// Each side's liveness timeout must be longer than the other's
    /// heartbeat interval, as the hellos carry them, or a quiet connection
    /// would be given up while both sides are well. Where either is missing
    /// there is nothing to check. Both sides of a connection come to the same
    /// verdict.
    pub fn check(&self, theirs: &PeerHello) -> Result<(), Incompatible> {
        if theirs.version != VERSION {
            return Err(Incompatible::Version {
                ours: VERSION,
                theirs: theirs.version,
            });
        }
        if theirs.format != self.format {
            return Err(Incompatible::Format {
                ours: self.format.clone(),
                theirs: theirs.format.clone(),
            });
        }
        if theirs.byte_order != self.byte_order {
            return Err(Incompatible::ByteOrder {
                format: self.format.clone(),
                ours: self.byte_order,
                theirs: theirs.byte_order,
            });
        }
        if let Some((interval, timeout)) =
            outlasts(theirs.heartbeat_interval, self.liveness_timeout)
        {
            return Err(Incompatible::HeartbeatTooSlow { interval, timeout });
        }
        if let Some((interval, timeout)) =
            outlasts(self.heartbeat_interval, theirs.liveness_timeout)
        {
            return Err(Incompatible::TimeoutTooShort { interval, timeout });
        }
        Ok(())
    }

    /// Reads the hello in `bytes` and checks it against this one.
    pub fn check_bytes(&self, bytes: &[u8]) -> Result<(), Incompatible> {
        self.check(&PeerHello::from_bytes(bytes)?)
    }
}

/// The hello a peer sent, of whatever version: read it with
/// [`PeerHello::from_bytes`] and check it with [`Hello::check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerHello {
    pub version: u16,
    pub format: String,
    pub byte_order: Option<ByteOrder>,
    /// How long the peer goes without sending before it sends a heartbeat,
    /// if it sends them, in whole milliseconds. None in a hello of another
    /// version.
    pub heartbeat_interval: Option<Duration>,
    /// How long the peer waits for something to arrive before giving the
    /// connection up, if it ever does, in whole milliseconds. None in a hello
    /// of another version.
    pub liveness_timeout: Option<Duration>,
}

impl PeerHello {
    /// Reads a hello, refusing bytes that aren't one with
    /// [`Incompatible::NoHello`].
    ///
    /// A hello of another version is read as far as every version agrees,
    /// so that checking it names the version.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Incompatible> {
        let (magic, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or(Incompatible::NoHello)?;
        let (version, rest) = rest.split_first_chunk::<2>().ok_or(Incompatible::NoHello)?;
        let (&[order], mut name) = rest.split_first_chunk::<1>().ok_or(Incompatible::NoHello)?;
        if *magic != MAGIC {
            return Err(Incompatible::NoHello);
        }
        let byte_order = match order {
            0 => None,
            1 => Some(ByteOrder::Little),
            2 => Some(ByteOrder::Big),
            _ => return Err(Incompatible::NoHello),
        };
        let version = u16::from_le_bytes(*version);
        let (mut heartbeat_interval, mut liveness_timeout) = (None, None);
        if version == VERSION {
            let (interval, rest) = name.split_first_chunk::<4>().ok_or(Incompatible::NoHello)?;
            let (timeout, rest) = rest.split_first_chunk::<4>().ok_or(Incompatible::NoHello)?;
            heartbeat_interval = from_millis(u32::from_le_bytes(*interval));
            liveness_timeout = from_millis(u32::from_le_bytes(*timeout));
            name = rest;
        }
        let format = std::str::from_utf8(name).map_err(|_| Incompatible::NoHello)?;
        Ok(Self {
            version,
            format: format.to_owned(),
            byte_order,
            heartbeat_interval,
            liveness_timeout,
        })
    }
}

/// This side's hello as the peer reads it: its durations in whole
/// milliseconds.
impl From<Hello> for PeerHello {
    fn from(hello: Hello) -> Self {
        Self {
            version: VERSION,
            format: hello.format,
            byte_order: hello.byte_order,
            heartbeat_interval: from_millis(interval_millis(hello.heartbeat_interval)),
            liveness_timeout: from_millis(timeout_millis(hello.liveness_timeout)),
        }
    }
}

// What every version's hello starts with, with room for `rest` more bytes.
fn header(version: u16, byte_order: Option<ByteOrder>, rest: usize) -> Vec<u8> {
    let order = match byte_order {
        None => 0,
        Some(ByteOrder::Little) => 1,
        Some(ByteOrder::Big) => 2,
    };
    let mut bytes = Vec::with_capacity(7 + rest);
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(&version.to_le_bytes());
    bytes.push(order);
    bytes
}

// Comparing what the wire carries, not the durations themselves, gives both
// sides the same verdict.
fn outlasts(interval: Option<Duration>, timeout: Option<Duration>) -> Option<(Duration, Duration)> {
    let (interval, timeout) = (interval?, timeout?);
    let (i, t) = (
        interval_millis(Some(interval)),
        timeout_millis(Some(timeout)),
    );
    (i != 0 && t != 0 && t <= i).then_some((interval, timeout))
}

// Intervals round up and timeouts down, so a pair that passes on the wire
// passes unrounded too. 0 is none, which a sub-millisecond timeout or a zero
// interval also becomes.
fn interval_millis(interval: Option<Duration>) -> u32 {
    interval.map_or(0, |d| saturate(d.as_nanos().div_ceil(1_000_000)))
}

fn timeout_millis(timeout: Option<Duration>) -> u32 {
    timeout.map_or(0, |d| saturate(d.as_millis()))
}

fn saturate(millis: u128) -> u32 {
    u32::try_from(millis).unwrap_or(u32::MAX)
}

fn from_millis(millis: u32) -> Option<Duration> {
    match millis {
        0 => None,
        millis => Some(Duration::from_millis(millis.into())),
    }
}

/// Why a [`PeerHello`] was refused.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum Incompatible {
    /// What the peer sent first was not a hello: it may not speak this
    /// protocol at all.
    #[error("the peer sent no hello, so it may not speak this protocol")]
    NoHello,
    #[error("the peer speaks protocol version {theirs}, not {ours}")]
    Version { ours: u16, theirs: u16 },
    #[error("the peer's format is {theirs:?}, not {ours:?}")]
    Format { ours: String, theirs: String },
    #[error(
        "the peer writes {format} values {}, not {}",
        order(*theirs),
        order(*ours)
    )]
    ByteOrder {
        format: String,
        ours: Option<ByteOrder>,
        theirs: Option<ByteOrder>,
    },
    /// The peer may go quiet for as long as this side waits before giving
    /// the connection up.
    #[error(
        "the peer's heartbeat interval of {interval:?} isn't shorter than our liveness timeout of {timeout:?}"
    )]
    HeartbeatTooSlow {
        interval: Duration,
        timeout: Duration,
    },
    /// This side may go quiet for as long as the peer waits before giving
    /// the connection up.
    #[error(
        "the peer's liveness timeout of {timeout:?} isn't longer than our heartbeat interval of {interval:?}"
    )]
    TimeoutTooShort {
        interval: Duration,
        timeout: Duration,
    },
}

fn order(order: Option<ByteOrder>) -> String {
    match order {
        Some(order) => order.to_string(),
        None => "in any byte order".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Fixed, Flat};
    use hegel::TestCase;
    use hegel::generators as gs;

    fn other(order: ByteOrder) -> ByteOrder {
        match order {
            ByteOrder::Little => ByteOrder::Big,
            ByteOrder::Big => ByteOrder::Little,
        }
    }

    /// A duration as a hello carries it, in whole milliseconds.
    fn millis(tc: &TestCase) -> Option<Duration> {
        tc.draw(gs::optional(gs::integers::<u32>().min_value(1)))
            .map(|ms| Duration::from_millis(ms.into()))
    }

    /// What a peer whose hello is `hello`, of any version, sends.
    fn sent(hello: &PeerHello) -> Vec<u8> {
        if hello.version == VERSION {
            let ours = Hello {
                format: hello.format.clone(),
                byte_order: hello.byte_order,
                heartbeat_interval: hello.heartbeat_interval,
                liveness_timeout: hello.liveness_timeout,
            };
            return ours.to_bytes();
        }
        let mut bytes = header(hello.version, hello.byte_order, hello.format.len());
        bytes.extend_from_slice(hello.format.as_bytes());
        bytes
    }

    #[hegel::test]
    fn hellos_round_trip(tc: TestCase) {
        let version = tc.draw(gs::integers::<u16>());
        // Only this version's hello carries the durations.
        let (heartbeat_interval, liveness_timeout) = if version == VERSION {
            (millis(&tc), millis(&tc))
        } else {
            (None, None)
        };
        let hello = PeerHello {
            version,
            format: tc.draw(gs::text()),
            byte_order: tc.draw(gs::sampled_from(vec![
                None,
                Some(ByteOrder::Little),
                Some(ByteOrder::Big),
            ])),
            heartbeat_interval,
            liveness_timeout,
        };
        assert_eq!(PeerHello::from_bytes(&sent(&hello)), Ok(hello));
    }

    #[test]
    fn the_layout_is_as_documented() {
        let hello = Hello::of::<Flat>().with_liveness(
            Some(Duration::from_millis(10_000)),
            Some(Duration::from_micros(30_000_900)),
        );
        let order = match ByteOrder::NATIVE {
            ByteOrder::Little => 1,
            ByteOrder::Big => 2,
        };
        let mut expected = b"LATN\x02\x00".to_vec();
        expected.push(order);
        expected.extend_from_slice(b"\x10\x27\0\0\x30\x75\0\0flat");
        assert_eq!(hello.to_bytes(), expected);
        assert_eq!(Hello::of::<Flat>().to_bytes()[7..15], [0; 8], "none is 0");
    }

    #[hegel::test]
    fn anything_but_a_hello_is_refused(tc: TestCase) {
        let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(64));
        if let Ok(hello) = PeerHello::from_bytes(&bytes) {
            assert_eq!(sent(&hello), bytes);
        }
        for bytes in [
            &b"LAT"[..],
            b"LATN\x02\x00",
            b"HTTP/1.1",
            b"LATN\x02\x00\x03\0\0\0\0\0\0\0\0flat",
            // Too short for this version's durations.
            b"LATN\x02\x00\x01flat",
            // A whole hello, but with the magic from before the crate was
            // renamed.
            b"RPC\0\x02\x00\x01\x10\x27\0\0\x30\x75\0\0flat",
        ] {
            assert_eq!(PeerHello::from_bytes(bytes), Err(Incompatible::NoHello));
        }
    }

    /// A peer of the version before, which sent no durations, is refused for
    /// its version.
    #[test]
    fn a_hello_of_version_one_names_its_version() {
        let theirs = PeerHello::from_bytes(b"LATN\x01\x00\x02flat").unwrap();
        assert_eq!(
            Hello::of::<Flat>().check(&theirs),
            Err(Incompatible::Version {
                ours: VERSION,
                theirs: 1
            })
        );
    }

    /// Fixed and Flat messages have the same bytes, so their peers connect.
    #[test]
    fn flat_and_fixed_share_an_identity() {
        assert_eq!(<Flat as Format>::ID, <Fixed as Format>::ID);
        assert_eq!(<Flat>::ID.byte_order, Some(ByteOrder::NATIVE));
        Hello::of::<Flat>()
            .check(&Hello::of::<Fixed>().into())
            .unwrap();
    }

    #[test]
    fn each_difference_is_named() {
        let ours = Hello::of::<Flat>();
        let same = PeerHello::from(ours.clone());
        let refused = |theirs: PeerHello| ours.check(&theirs).unwrap_err();
        assert_eq!(
            refused(PeerHello {
                version: 3,
                ..same.clone()
            }),
            Incompatible::Version {
                ours: VERSION,
                theirs: 3
            }
        );
        assert!(matches!(
            refused(PeerHello {
                format: "postcard".into(),
                byte_order: None,
                ..same.clone()
            }),
            Incompatible::Format { .. }
        ));
        let swapped = refused(PeerHello {
            byte_order: Some(other(ByteOrder::NATIVE)),
            ..same.clone()
        });
        assert_eq!(
            swapped.to_string(),
            format!(
                "the peer writes flat values {}, not {}",
                other(ByteOrder::NATIVE),
                ByteOrder::NATIVE
            )
        );
    }

    /// Two sides connect exactly when each one's timeout, where it has one,
    /// is longer than the other's interval, where it has one; and both sides
    /// agree, each naming the same pair.
    #[hegel::test]
    fn timeouts_must_outlast_the_peers_heartbeats(tc: TestCase) {
        // Durations near each other, unrounded, to reach the edges.
        let duration = || {
            let micros = tc.draw(gs::integers::<u64>().min_value(1).max_value(5_000));
            tc.draw(gs::optional(gs::just(Duration::from_micros(micros))))
        };
        let a = Hello::of::<Flat>().with_liveness(duration(), duration());
        let b = Hello::of::<Flat>().with_liveness(duration(), duration());

        let wire = |hello: &Hello| PeerHello::from_bytes(&hello.to_bytes()).unwrap();
        let fits = |interval: Option<Duration>, timeout: Option<Duration>| match (
            interval_millis(interval),
            timeout_millis(timeout),
        ) {
            (0, _) | (_, 0) => true,
            (i, t) => t > i,
        };
        let expected = fits(b.heartbeat_interval, a.liveness_timeout)
            && fits(a.heartbeat_interval, b.liveness_timeout);
        let (at_a, at_b) = (a.check(&wire(&b)), b.check(&wire(&a)));
        assert_eq!(at_a.is_ok(), expected, "{at_a:?}");
        assert_eq!(at_b.is_ok(), expected, "{at_b:?}");
        // Rounding only ever refuses: what connects fits unrounded.
        if expected {
            for (interval, timeout) in [
                (b.heartbeat_interval, a.liveness_timeout),
                (a.heartbeat_interval, b.liveness_timeout),
            ] {
                if let (Some(interval), Some(timeout)) = (interval, timeout) {
                    assert!(timeout > interval || timeout_millis(Some(timeout)) == 0);
                }
            }
        }

        // Each side names its own setting as it has it.
        for (side, result) in [(&a, at_a), (&b, at_b)] {
            match result {
                Ok(()) => {}
                Err(Incompatible::HeartbeatTooSlow { timeout, .. }) => {
                    assert_eq!(Some(timeout), side.liveness_timeout);
                }
                Err(Incompatible::TimeoutTooShort { interval, .. }) => {
                    assert_eq!(Some(interval), side.heartbeat_interval);
                }
                Err(other) => panic!("refused for {other}"),
            }
        }
    }

    /// A refusal names whose setting falls short.
    #[test]
    fn a_timeout_longer_than_the_interval_connects() {
        let side = |interval, timeout| {
            Hello::of::<Flat>().with_liveness(
                Some(Duration::from_millis(interval)),
                Some(Duration::from_millis(timeout)),
            )
        };
        side(10, 30).check(&side(10, 30).into()).unwrap();
        assert_eq!(
            side(10, 30).check(&side(30, 60).into()),
            Err(Incompatible::HeartbeatTooSlow {
                interval: Duration::from_millis(30),
                timeout: Duration::from_millis(30),
            })
        );
        assert_eq!(
            side(30, 60).check(&side(10, 30).into()),
            Err(Incompatible::TimeoutTooShort {
                interval: Duration::from_millis(30),
                timeout: Duration::from_millis(30),
            })
        );
    }
}
