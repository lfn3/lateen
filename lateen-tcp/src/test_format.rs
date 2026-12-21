use lateen_core::{CarryFrom, Encodes, Format, FormatId, Holds};

/// A format for tests whose bodies are bytes, written as they are.
pub enum Bytes {}

// Native, so the tests can check that byte orders are compared.
impl Format for Bytes {
    const ID: FormatId = FormatId::native("test-bytes");
    type Incoming<'a> = &'a [u8];
    type Outgoing<'a> = &'a mut Vec<u8>;
    type Error = std::io::Error;
    type Body = Vec<u8>;
    type Scratch = ();

    fn encode<'a, T: CarryFrom<'a, Self>>(value: T) -> Result<Vec<u8>, std::io::Error> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn incoming<'a>(body: &'a mut Vec<u8>, (): &'a ()) -> &'a [u8] {
        body
    }
}

impl Holds<Bytes> for Vec<u8> {
    fn incoming<'a>(&'a mut self, scratch: &'a ()) -> &'a [u8] {
        Bytes::incoming(self, scratch)
    }
}

impl Encodes<'_, Vec<u8>> for Bytes {
    fn write(value: Vec<u8>, out: &mut Vec<u8>) -> Result<(), std::io::Error> {
        out.extend(value);
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<Vec<u8>, std::io::Error> {
        Ok(msg.to_vec())
    }
}
