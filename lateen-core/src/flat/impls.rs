//! [`Flat`] for the standard library's variable-size types.

use super::{Flat, FlatError, Reader, Writer};
use std::borrow::Cow;

impl<'a> Flat<'a> for &'a str {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        w.put_len(value.len())?;
        w.put(value.as_bytes())
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        let len = r.take_len()?;
        std::str::from_utf8(r.take(len)?).map_err(|_| FlatError::NotUtf8)
    }
}

impl<'a> Flat<'a> for String {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        <&str>::write(&value.as_str(), w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        <&str>::read(r).map(String::from)
    }
}

impl<'a> Flat<'a> for Cow<'a, str> {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        <&str>::write(&&**value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        <&str>::read(r).map(Cow::Borrowed)
    }
}

impl<'a, T: Flat<'a>> Flat<'a> for &'a [T] {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        w.put_len(value.len())?;
        T::write_items(value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        let len = r.take_len()?;
        T::read_items(r, len)
    }
}

impl<'a, T: Flat<'a>> Flat<'a> for Vec<T> {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        w.put_len(value.len())?;
        T::write_items(value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        let len = r.take_len()?;
        r.nested(|r| {
            let mut items = Vec::with_capacity(r.capacity::<T>(len));
            for _ in 0..len {
                let start = r.pos;
                items.push(T::read(r)?);
                r.check_item(len, start)?;
            }
            Ok(items)
        })
    }
}

impl<'a, T: Flat<'a> + Clone> Flat<'a> for Cow<'a, [T]> {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        w.put_len(value.len())?;
        T::write_items(value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        <&[T]>::read(r).map(Cow::Borrowed)
    }
}

impl<'a, T: Flat<'a>> Flat<'a> for Option<T> {
    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        match value {
            None => w.put_len(0),
            Some(value) => {
                w.put_len(1)?;
                T::write(value, w)
            }
        }
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        match r.take_len()? {
            0 => Ok(None),
            1 => T::read(r).map(Some),
            _ => Err(FlatError::Invalid("Option")),
        }
    }
}

/// Laid out as the value it holds.
impl<'a, T: Flat<'a>> Flat<'a> for Box<T> {
    const FIXED: bool = T::FIXED;

    fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
        T::write(value, w)
    }

    fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
        r.nested(|r| T::read(r).map(Box::new))
    }
}

/// Tuples are laid out as structs.
macro_rules! tuples {
    ($(($($t:ident $i:tt),+))*) => {$(
        impl<'a, $($t: Flat<'a>),+> Flat<'a> for ($($t,)+) {
            fn write(value: &Self, w: &mut Writer<'_>) -> Result<(), FlatError> {
                $(if $t::FIXED { $t::write(&value.$i, w)?; })+
                $(if !$t::FIXED { $t::write(&value.$i, w)?; })+
                Ok(())
            }

            fn read(r: &mut Reader<'a>) -> Result<Self, FlatError> {
                let fixed = ($(if $t::FIXED { Some($t::read(r)?) } else { None },)+);
                Ok(($(match fixed.$i {
                    Some(value) => value,
                    None => $t::read(r)?,
                },)+))
            }
        }
    )*};
}

tuples! {
    (A 0)
    (A 0, B 1)
    (A 0, B 1, C 2)
    (A 0, B 1, C 2, D 3)
}
