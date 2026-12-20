//! The peer check: before any batch, each side of a connection sends a
//! [`Hello`] naming its protocol version, its format and, for formats whose
//! bytes depend on it, its byte order. A side whose peer's hello doesn't
//! match its own refuses the connection.
//!
//! It checks only what can never be compatible. Whether two versions of a
//! message agree is not checked: peers with the same format and byte order
//! connect whatever their messages look like.

use crate::Format;
use std::fmt;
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

/// What a side of a connection sends before anything else. See the
/// [byte layout](crate::frame#byte-layout).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    pub version: u16,
    pub format: String,
    pub byte_order: Option<ByteOrder>,
}

/// The first bytes of every hello.
pub const MAGIC: [u8; 4] = *b"RPC\0";

/// The version of the protocol: the hello and the batches after it.
pub const VERSION: u16 = 1;

impl Hello {
    /// The hello of a peer using format `F`.
    pub fn of<F: Format>() -> Self {
        Self {
            version: VERSION,
            format: F::ID.name.to_owned(),
            byte_order: F::ID.byte_order,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let order = match self.byte_order {
            None => 0,
            Some(ByteOrder::Little) => 1,
            Some(ByteOrder::Big) => 2,
        };
        let mut bytes = Vec::with_capacity(7 + self.format.len());
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&self.version.to_le_bytes());
        bytes.push(order);
        bytes.extend_from_slice(self.format.as_bytes());
        bytes
    }

    /// Reads a hello, refusing bytes that aren't one with
    /// [`Incompatible::NoHello`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Incompatible> {
        let (magic, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or(Incompatible::NoHello)?;
        let (version, rest) = rest.split_first_chunk::<2>().ok_or(Incompatible::NoHello)?;
        let (&[order], name) = rest.split_first_chunk::<1>().ok_or(Incompatible::NoHello)?;
        if *magic != MAGIC {
            return Err(Incompatible::NoHello);
        }
        let byte_order = match order {
            0 => None,
            1 => Some(ByteOrder::Little),
            2 => Some(ByteOrder::Big),
            _ => return Err(Incompatible::NoHello),
        };
        let format = std::str::from_utf8(name).map_err(|_| Incompatible::NoHello)?;
        Ok(Self {
            version: u16::from_le_bytes(*version),
            format: format.to_owned(),
            byte_order,
        })
    }

    /// Checks that a peer whose hello is `theirs` can talk to one whose
    /// hello is this.
    pub fn check(&self, theirs: &Self) -> Result<(), Incompatible> {
        if theirs.version != self.version {
            return Err(Incompatible::Version {
                ours: self.version,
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
        Ok(())
    }

    /// Reads the hello in `bytes` and checks it against this one.
    pub fn check_bytes(&self, bytes: &[u8]) -> Result<(), Incompatible> {
        self.check(&Self::from_bytes(bytes)?)
    }
}

/// Why a peer's [`Hello`] was refused.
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

    #[hegel::test]
    fn hellos_round_trip(tc: TestCase) {
        let hello = Hello {
            version: tc.draw(gs::integers::<u16>()),
            format: tc.draw(gs::text()),
            byte_order: tc.draw(gs::sampled_from(vec![
                None,
                Some(ByteOrder::Little),
                Some(ByteOrder::Big),
            ])),
        };
        assert_eq!(Hello::from_bytes(&hello.to_bytes()), Ok(hello));
    }

    #[test]
    fn the_layout_is_as_documented() {
        let hello = Hello {
            version: 1,
            format: "flat".into(),
            byte_order: Some(ByteOrder::Big),
        };
        assert_eq!(hello.to_bytes(), b"RPC\0\x01\x00\x02flat");
    }

    #[hegel::test]
    fn anything_but_a_hello_is_refused(tc: TestCase) {
        let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(64));
        if let Ok(hello) = Hello::from_bytes(&bytes) {
            assert_eq!(hello.to_bytes(), bytes);
        }
        for bytes in [
            &b"RPC"[..],
            b"RPC\0\x01\x00",
            b"HTTP/1.1",
            b"RPC\0\x01\x00\x03flat",
        ] {
            assert_eq!(Hello::from_bytes(bytes), Err(Incompatible::NoHello));
        }
    }

    /// Fixed and Flat messages have the same bytes, so their peers connect.
    #[test]
    fn flat_and_fixed_share_an_identity() {
        assert_eq!(<Flat as Format>::ID, <Fixed as Format>::ID);
        assert_eq!(<Flat>::ID.byte_order, Some(ByteOrder::NATIVE));
        Hello::of::<Flat>().check(&Hello::of::<Fixed>()).unwrap();
    }

    #[test]
    fn each_difference_is_named() {
        let ours = Hello::of::<Flat>();
        let refused = |theirs: Hello| ours.check(&theirs).unwrap_err();
        assert_eq!(
            refused(Hello {
                version: 2,
                ..ours.clone()
            }),
            Incompatible::Version { ours: 1, theirs: 2 }
        );
        assert!(matches!(
            refused(Hello {
                format: "postcard".into(),
                byte_order: None,
                ..ours.clone()
            }),
            Incompatible::Format { .. }
        ));
        let swapped = refused(Hello {
            byte_order: Some(other(ByteOrder::NATIVE)),
            ..ours.clone()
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
}
