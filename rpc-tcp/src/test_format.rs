use rpc_core::{Carry, Encodes, Format, FormatId};

/// A format for tests whose bodies are bytes, written as they are.
pub enum Bytes {}

// Native, so the tests can check that byte orders are compared.
impl Format for Bytes {
    const ID: FormatId = FormatId::native("test-bytes");
    type Incoming<'a> = &'a [u8];
    type Outgoing<'a> = &'a mut Vec<u8>;
    type Error = std::io::Error;
    type Body = Vec<u8>;

    fn encode<T: Carry<Self>>(value: T) -> Result<Vec<u8>, std::io::Error> {
        let mut body = Vec::new();
        T::write(value, &mut body)?;
        Ok(body)
    }

    fn decode<T: Carry<Self>>(body: Vec<u8>) -> Result<T, std::io::Error> {
        T::read(&body)
    }
}

impl Encodes<Vec<u8>> for Bytes {
    fn write(value: Vec<u8>, out: &mut Vec<u8>) -> Result<(), std::io::Error> {
        out.extend(value);
        Ok(())
    }

    fn read(msg: &[u8]) -> Result<Vec<u8>, std::io::Error> {
        Ok(msg.to_vec())
    }
}
