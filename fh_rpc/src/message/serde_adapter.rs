//! Optional `serde-adapter` feature: `Serde<T>` wraps serde types via fh_data.

use std::fmt;

use bytes::Bytes;
use serde::de::{self, DeserializeOwned, MapAccess, SeqAccess, Visitor};
use serde::ser::{self, SerializeMap, SerializeSeq, SerializeStruct, SerializeTuple};

use crate::error::{RpcError, StatusCode};

use super::{Decode, DecodeError, DecodeOwned, Encode, EncodeError, OwnedPayload};

/// Wrapper adapting `serde` types to fh_rpc message contracts.
#[derive(Clone, Debug, PartialEq)]
pub struct Serde<T>(pub T);

impl<T> Serde<T> {
    pub fn new(value: T) -> Self {
        Serde(value)
    }

    pub fn into_inner(self) -> T {
        self.0
    }
}

#[derive(Debug, Clone)]
struct AdapterError(String);

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AdapterError {}
impl ser::Error for AdapterError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        AdapterError(msg.to_string())
    }
}
impl de::Error for AdapterError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        AdapterError(msg.to_string())
    }
}

struct DocSer<'a> {
    b: &'a mut fh_data::DocBuilder<'static>,
}

impl<'a> DocSer<'a> {
    fn map_err(e: fh_data::Error) -> AdapterError {
        AdapterError(format!("fh_data builder error: {e}"))
    }
}

impl<'a> ser::Serializer for &'a mut DocSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    type SerializeSeq = SeqSer<'a>;
    type SerializeTuple = SeqSer<'a>;
    type SerializeTupleStruct = SeqSer<'a>;
    type SerializeTupleVariant = SeqSer<'a>;
    type SerializeMap = MapSer<'a>;
    type SerializeStruct = StructSer<'a>;
    type SerializeStructVariant = StructSer<'a>;

    fn serialize_bool(self, v: bool) -> Result<(), AdapterError> {
        self.b.bool(v).map_err(DocSer::map_err)
    }
    fn serialize_i8(self, v: i8) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_i16(self, v: i16) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_i32(self, v: i32) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_i64(self, v: i64) -> Result<(), AdapterError> {
        self.b.int(v).map_err(DocSer::map_err)
    }
    fn serialize_u8(self, v: u8) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_u16(self, v: u16) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_u32(self, v: u32) -> Result<(), AdapterError> {
        self.b.int(v as i64).map_err(DocSer::map_err)
    }
    fn serialize_u64(self, v: u64) -> Result<(), AdapterError> {
        let i = i64::try_from(v)
            .map_err(|_| AdapterError("u64 value exceeds FhBin signed integer range".into()))?;
        self.b.int(i).map_err(DocSer::map_err)
    }
    fn serialize_f32(self, v: f32) -> Result<(), AdapterError> {
        self.b.dec(v as f64).map_err(DocSer::map_err)
    }
    fn serialize_f64(self, v: f64) -> Result<(), AdapterError> {
        self.b.dec(v).map_err(DocSer::map_err)
    }
    fn serialize_char(self, v: char) -> Result<(), AdapterError> {
        let mut s = [0u8; 4];
        self.b.str(v.encode_utf8(&mut s)).map_err(DocSer::map_err)
    }
    fn serialize_str(self, v: &str) -> Result<(), AdapterError> {
        self.b.str(v).map_err(DocSer::map_err)
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<(), AdapterError> {
        self.b.bytes(v).map_err(DocSer::map_err)
    }
    fn serialize_none(self) -> Result<(), AdapterError> {
        self.b.null().map_err(DocSer::map_err)
    }
    fn serialize_some<T: ?Sized + serde::Serialize>(self, value: &T) -> Result<(), AdapterError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), AdapterError> {
        self.b.null().map_err(DocSer::map_err)
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), AdapterError> {
        self.b.null().map_err(DocSer::map_err)
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), AdapterError> {
        self.b.str(variant).map_err(DocSer::map_err)
    }
    fn serialize_newtype_struct<T: ?Sized + serde::Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + serde::Serialize>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), AdapterError> {
        self.b.begin_object().map_err(DocSer::map_err)?;
        self.b.key(variant).map_err(DocSer::map_err)?;
        value.serialize(&mut DocSer { b: self.b })?;
        self.b.end_object().map_err(DocSer::map_err)
    }
    fn serialize_seq(self, _len: Option<usize>) -> Result<SeqSer<'a>, AdapterError> {
        self.b.begin_array().map_err(DocSer::map_err)?;
        Ok(SeqSer { b: self.b })
    }
    fn serialize_tuple(self, len: usize) -> Result<SeqSer<'a>, AdapterError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<SeqSer<'a>, AdapterError> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<SeqSer<'a>, AdapterError> {
        self.b.begin_object().map_err(DocSer::map_err)?;
        self.b.key(variant).map_err(DocSer::map_err)?;
        self.b.begin_array().map_err(DocSer::map_err)?;
        let _ = len;
        Ok(SeqSer { b: self.b })
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<MapSer<'a>, AdapterError> {
        self.b.begin_object().map_err(DocSer::map_err)?;
        Ok(MapSer { b: self.b })
    }
    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<StructSer<'a>, AdapterError> {
        self.b.begin_object().map_err(DocSer::map_err)?;
        Ok(StructSer { b: self.b })
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<StructSer<'a>, AdapterError> {
        self.b.begin_object().map_err(DocSer::map_err)?;
        self.b.key(variant).map_err(DocSer::map_err)?;
        self.b.begin_object().map_err(DocSer::map_err)?;
        Ok(StructSer { b: self.b })
    }
}

struct SeqSer<'a> {
    b: &'a mut fh_data::DocBuilder<'static>,
}

impl<'a> SerializeSeq for SeqSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_element<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_array().map_err(DocSer::map_err)
    }
}

impl<'a> SerializeTuple for SeqSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_element<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_array().map_err(DocSer::map_err)
    }
}

impl<'a> ser::SerializeTupleStruct for SeqSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_array().map_err(DocSer::map_err)
    }
}

impl<'a> ser::SerializeTupleVariant for SeqSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_array().map_err(DocSer::map_err)?;
        self.b.end_object().map_err(DocSer::map_err)
    }
}

struct MapSer<'a> {
    b: &'a mut fh_data::DocBuilder<'static>,
}

impl<'a> SerializeMap for MapSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_key<T: ?Sized + serde::Serialize>(&mut self, key: &T) -> Result<(), AdapterError> {
        let mut key_ser = KeySer { out: String::new() };
        key.serialize(&mut key_ser)?;
        self.b.key(key_ser.out).map_err(DocSer::map_err)
    }
    fn serialize_value<T: ?Sized + serde::Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), AdapterError> {
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_object().map_err(DocSer::map_err)
    }
}

struct StructSer<'a> {
    b: &'a mut fh_data::DocBuilder<'static>,
}

impl<'a> SerializeStruct for StructSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), AdapterError> {
        self.b.key(key).map_err(DocSer::map_err)?;
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_object().map_err(DocSer::map_err)
    }
}

impl<'a> ser::SerializeStructVariant for StructSer<'a> {
    type Ok = ();
    type Error = AdapterError;
    fn serialize_field<T: ?Sized + serde::Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), AdapterError> {
        self.b.key(key).map_err(DocSer::map_err)?;
        value.serialize(&mut DocSer { b: self.b })
    }
    fn end(self) -> Result<(), AdapterError> {
        self.b.end_object().map_err(DocSer::map_err)?;
        self.b.end_object().map_err(DocSer::map_err)
    }
}

struct KeySer {
    out: String,
}

impl ser::Serializer for &mut KeySer {
    type Ok = ();
    type Error = AdapterError;
    type SerializeSeq = ser::Impossible<(), AdapterError>;
    type SerializeTuple = ser::Impossible<(), AdapterError>;
    type SerializeTupleStruct = ser::Impossible<(), AdapterError>;
    type SerializeTupleVariant = ser::Impossible<(), AdapterError>;
    type SerializeMap = ser::Impossible<(), AdapterError>;
    type SerializeStruct = ser::Impossible<(), AdapterError>;
    type SerializeStructVariant = ser::Impossible<(), AdapterError>;

    fn serialize_str(self, v: &str) -> Result<(), AdapterError> {
        self.out.push_str(v);
        Ok(())
    }
    fn serialize_char(self, v: char) -> Result<(), AdapterError> {
        self.out.push(v);
        Ok(())
    }
    fn serialize_bool(self, v: bool) -> Result<(), AdapterError> {
        self.out.push_str(if v { "true" } else { "false" });
        Ok(())
    }
    fn serialize_i64(self, v: i64) -> Result<(), AdapterError> {
        self.out.push_str(&v.to_string());
        Ok(())
    }
    fn serialize_u64(self, v: u64) -> Result<(), AdapterError> {
        let i = i64::try_from(v)
            .map_err(|_| AdapterError("u64 value exceeds FhBin signed integer range".into()))?;
        self.out.push_str(&i.to_string());
        Ok(())
    }
    fn serialize_i32(self, v: i32) -> Result<(), AdapterError> {
        self.serialize_i64(v as i64)
    }
    fn serialize_u32(self, v: u32) -> Result<(), AdapterError> {
        self.serialize_u64(v as u64)
    }
    fn serialize_i16(self, v: i16) -> Result<(), AdapterError> {
        self.serialize_i64(v as i64)
    }
    fn serialize_u16(self, v: u16) -> Result<(), AdapterError> {
        self.serialize_u64(v as u64)
    }
    fn serialize_i8(self, v: i8) -> Result<(), AdapterError> {
        self.serialize_i64(v as i64)
    }
    fn serialize_u8(self, v: u8) -> Result<(), AdapterError> {
        self.serialize_u64(v as u64)
    }
    fn serialize_f64(self, v: f64) -> Result<(), AdapterError> {
        self.serialize_str(&v.to_string())
    }
    fn serialize_f32(self, v: f32) -> Result<(), AdapterError> {
        self.serialize_str(&v.to_string())
    }
    fn serialize_none(self) -> Result<(), AdapterError> {
        Err(AdapterError("map key cannot be none".into()))
    }
    fn serialize_some<T: ?Sized + serde::Serialize>(self, v: &T) -> Result<(), AdapterError> {
        v.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), AdapterError> {
        Err(AdapterError("map key cannot be unit".into()))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), AdapterError> {
        self.serialize_unit()
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        v: &'static str,
    ) -> Result<(), AdapterError> {
        self.serialize_str(v)
    }
    fn serialize_newtype_struct<T: ?Sized + serde::Serialize>(
        self,
        _: &'static str,
        v: &T,
    ) -> Result<(), AdapterError> {
        v.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + serde::Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<(), AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<(), AdapterError> {
        Err(AdapterError("bytes map key not supported".into()))
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleStruct, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStruct, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, AdapterError> {
        Err(AdapterError("unsupported map key".into()))
    }
}

impl<T: serde::Serialize> Encode for Serde<T> {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let mut b = fh_data::DocBuilder::new();
        self.0
            .serialize(&mut DocSer { b: &mut b })
            .map_err(|e| EncodeError::Other(e.to_string()))?;
        let doc = b.finish().map_err(EncodeError::FhBin)?;
        doc.encode_fhbin_into(out).map_err(EncodeError::FhBin)
    }
}

// ---- Deserializer ----

#[derive(Clone, Copy)]
struct NodeDe<'d> {
    node: fh_data::NodeView<'d>,
}

struct SeqDe<'d> {
    iter: fh_data::Children<'d>,
}

impl<'de, 'd> SeqAccess<'de> for SeqDe<'d>
where
    'd: 'de,
{
    type Error = AdapterError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, AdapterError> {
        match self.iter.next() {
            Some(node) => seed.deserialize(NodeDe { node }).map(Some),
            None => Ok(None),
        }
    }
}

struct MapDe<'d> {
    iter: fh_data::Entries<'d>,
    value: Option<fh_data::NodeView<'d>>,
}

impl<'de, 'd> MapAccess<'de> for MapDe<'d>
where
    'd: 'de,
{
    type Error = AdapterError;
    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, AdapterError> {
        match self.iter.next() {
            Some((key, value)) => {
                let key_str = std::str::from_utf8(key)
                    .map_err(|_| AdapterError("non-utf8 object key".into()))?;
                self.value = Some(value);
                seed.deserialize(StrDe(key_str)).map(Some)
            }
            None => Ok(None),
        }
    }
    fn next_value_seed<V: de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, AdapterError> {
        let node = self
            .value
            .take()
            .ok_or_else(|| AdapterError("value requested before key".into()))?;
        seed.deserialize(NodeDe { node })
    }
}

struct StrDe<'a>(&'a str);

fn deserialize_signed_node<'de, V: Visitor<'de>>(
    node: fh_data::NodeView<'_>,
    visitor: V,
    min: i64,
    max: i64,
) -> Result<V::Value, AdapterError> {
    let value: i64 = if node.is_int() {
        node.as_i64()
            .ok_or_else(|| AdapterError("expected signed integer".into()))?
    } else if node.is_dec() {
        let f = node
            .as_f64()
            .ok_or_else(|| AdapterError("expected signed integer".into()))?;
        if !f.is_finite() || f.fract() != 0.0 {
            return Err(AdapterError("expected signed integer".into()));
        }
        if f < min as f64 || f >= max as f64 + 1.0 {
            return Err(AdapterError("signed integer out of range".into()));
        }
        f as i64
    } else {
        return Err(AdapterError("expected signed integer".into()));
    };
    if value < min || value > max {
        return Err(AdapterError("signed integer out of range".into()));
    }
    visitor.visit_i64(value)
}

fn deserialize_unsigned_node<'de, V: Visitor<'de>>(
    node: fh_data::NodeView<'_>,
    visitor: V,
    max: u64,
) -> Result<V::Value, AdapterError> {
    let value: u64 = if node.is_int() {
        let v = node
            .as_i64()
            .ok_or_else(|| AdapterError("expected unsigned integer".into()))?;
        u64::try_from(v).map_err(|_| AdapterError("expected unsigned integer".into()))?
    } else if node.is_dec() {
        let f = node
            .as_f64()
            .ok_or_else(|| AdapterError("expected unsigned integer".into()))?;
        if !f.is_finite() || f.fract() != 0.0 || f < 0.0 || f >= u64::MAX as f64 + 1.0 {
            return Err(AdapterError("expected unsigned integer".into()));
        }
        f as u64
    } else {
        return Err(AdapterError("expected unsigned integer".into()));
    };
    if value > max {
        return Err(AdapterError("unsigned integer out of range".into()));
    }
    visitor.visit_u64(value)
}

impl<'de, 'a> de::Deserializer<'de> for StrDe<'a> {
    type Error = AdapterError;
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        visitor.visit_str(self.0)
    }
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        match self.0 {
            "true" => visitor.visit_bool(true),
            "false" => visitor.visit_bool(false),
            _ => Err(AdapterError("expected bool map key".into())),
        }
    }
    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_i64(visitor, i8::MIN as i64, i8::MAX as i64)
    }
    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_i64(visitor, i16::MIN as i64, i16::MAX as i64)
    }
    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_i64(visitor, i32::MIN as i64, i32::MAX as i64)
    }
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_i64(visitor, i64::MIN, i64::MAX)
    }
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_u64(visitor, u8::MAX as u64)
    }
    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_u64(visitor, u16::MAX as u64)
    }
    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_u64(visitor, u32::MAX as u64)
    }
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.parse_u64(visitor, i64::MAX as u64)
    }
    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let v: f64 = self
            .0
            .parse()
            .map_err(|_| AdapterError("expected float map key".into()))?;
        visitor.visit_f64(v)
    }
    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let v: f64 = self
            .0
            .parse()
            .map_err(|_| AdapterError("expected float map key".into()))?;
        visitor.visit_f64(v)
    }
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let mut chars = self.0.chars();
        let c = chars
            .next()
            .ok_or_else(|| AdapterError("empty char map key".into()))?;
        if chars.next().is_some() {
            return Err(AdapterError("expected single-character map key".into()));
        }
        visitor.visit_char(c)
    }
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        visitor.visit_str(self.0)
    }
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        visitor.visit_str(self.0)
    }
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        visitor.visit_str(self.0)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        visitor.visit_enum(StrEnum { variant: self.0 })
    }
    serde::forward_to_deserialize_any! {
        bytes byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map
        struct ignored_any
    }
}

impl<'a> StrDe<'a> {
    fn parse_i64<'de, V: Visitor<'de>>(
        self,
        visitor: V,
        min: i64,
        max: i64,
    ) -> Result<V::Value, AdapterError> {
        let v = self
            .0
            .parse::<i64>()
            .map_err(|_| AdapterError("expected signed integer map key".into()))?;
        if v < min || v > max {
            return Err(AdapterError("signed integer map key out of range".into()));
        }
        visitor.visit_i64(v)
    }

    fn parse_u64<'de, V: Visitor<'de>>(
        self,
        visitor: V,
        max: u64,
    ) -> Result<V::Value, AdapterError> {
        let v = self
            .0
            .parse::<u64>()
            .map_err(|_| AdapterError("expected unsigned integer map key".into()))?;
        if v > max {
            return Err(AdapterError("unsigned integer map key out of range".into()));
        }
        visitor.visit_u64(v)
    }
}

impl<'de, 'd> de::Deserializer<'de> for NodeDe<'d>
where
    'd: 'de,
{
    type Error = AdapterError;
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let n = self.node;
        if n.is_null() {
            visitor.visit_unit()
        } else if n.is_bool() {
            visitor.visit_bool(n.as_bool().unwrap_or(false))
        } else if n.is_int() {
            visitor.visit_i64(n.as_i64().unwrap_or(0))
        } else if n.is_dec() {
            visitor.visit_f64(n.as_f64().unwrap_or(0.0))
        } else if n.is_text() {
            let s = n
                .as_str()
                .map_err(|e| AdapterError(format!("invalid text: {e}")))?;
            visitor.visit_str(s)
        } else if n.is_bin() {
            visitor.visit_bytes(n.as_bytes().unwrap_or(&[]))
        } else if n.is_array() {
            let view = n
                .as_array()
                .ok_or_else(|| AdapterError("array view failed".into()))?;
            visitor.visit_seq(SeqDe { iter: view.iter() })
        } else if n.is_object() {
            let view = n
                .as_object()
                .ok_or_else(|| AdapterError("object view failed".into()))?;
            visitor.visit_map(MapDe {
                iter: view.entries(),
                value: None,
            })
        } else {
            Err(AdapterError("unknown node type".into()))
        }
    }
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let v = self
            .node
            .as_bool()
            .ok_or_else(|| AdapterError("expected bool".into()))?;
        visitor.visit_bool(v)
    }
    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_signed_node(self.node, visitor, i8::MIN as i64, i8::MAX as i64)
    }
    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_signed_node(self.node, visitor, i16::MIN as i64, i16::MAX as i64)
    }
    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_signed_node(self.node, visitor, i32::MIN as i64, i32::MAX as i64)
    }
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_signed_node(self.node, visitor, i64::MIN, i64::MAX)
    }
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_unsigned_node(self.node, visitor, u8::MAX as u64)
    }
    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_unsigned_node(self.node, visitor, u16::MAX as u64)
    }
    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_unsigned_node(self.node, visitor, u32::MAX as u64)
    }
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        deserialize_unsigned_node(self.node, visitor, u64::MAX)
    }
    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.deserialize_f64(visitor)
    }
    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        if let Some(v) = self.node.as_f64() {
            return visitor.visit_f64(v);
        }
        if let Some(v) = self.node.as_i64() {
            return visitor.visit_f64(v as f64);
        }
        Err(AdapterError("expected number".into()))
    }
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let s = self
            .node
            .as_str()
            .map_err(|e| AdapterError(format!("{e}")))?;
        let mut chars = s.chars();
        let c = chars
            .next()
            .ok_or_else(|| AdapterError("empty string for char".into()))?;
        if chars.next().is_some() {
            return Err(AdapterError("expected single-character string".into()));
        }
        visitor.visit_char(c)
    }
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let s = self
            .node
            .as_str()
            .map_err(|e| AdapterError(format!("{e}")))?;
        visitor.visit_str(s)
    }
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.deserialize_str(visitor)
    }
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let b = self
            .node
            .as_bytes()
            .ok_or_else(|| AdapterError("expected bytes".into()))?;
        visitor.visit_bytes(b)
    }
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.deserialize_bytes(visitor)
    }
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        if self.node.is_null() {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }
    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        if self.node.is_null() {
            visitor.visit_unit()
        } else {
            Err(AdapterError("expected null for unit".into()))
        }
    }
    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        self.deserialize_unit(visitor)
    }
    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        visitor.visit_newtype_struct(self)
    }
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let view = self
            .node
            .as_array()
            .ok_or_else(|| AdapterError("expected array".into()))?;
        visitor.visit_seq(SeqDe { iter: view.iter() })
    }
    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        let view = self
            .node
            .as_object()
            .ok_or_else(|| AdapterError("expected object".into()))?;
        visitor.visit_map(MapDe {
            iter: view.entries(),
            value: None,
        })
    }
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        self.deserialize_map(visitor)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        if self.node.is_text() {
            let variant = self
                .node
                .as_str()
                .map_err(|e| AdapterError(format!("{e}")))?;
            return visitor.visit_enum(StrEnum { variant });
        }
        let view = self
            .node
            .as_object()
            .ok_or_else(|| AdapterError("expected enum".into()))?;
        let mut entries = view.entries();
        let (key, value) = entries
            .next()
            .ok_or_else(|| AdapterError("empty enum object".into()))?;
        if entries.next().is_some() {
            return Err(AdapterError(
                "enum object must contain exactly one variant entry".into(),
            ));
        }
        let variant =
            std::str::from_utf8(key).map_err(|_| AdapterError("invalid variant name".into()))?;
        visitor.visit_enum(EnumDe {
            variant,
            value: NodeDe { node: value },
        })
    }
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, AdapterError> {
        self.deserialize_str(visitor)
    }
    fn deserialize_ignored_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        visitor.visit_unit()
    }
}

struct StrEnum<'a> {
    variant: &'a str,
}

impl<'de, 'a> de::EnumAccess<'de> for StrEnum<'a> {
    type Error = AdapterError;
    type Variant = UnitVariant;
    fn variant_seed<V: de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), AdapterError> {
        let v = seed.deserialize(StrDe(self.variant))?;
        Ok((v, UnitVariant))
    }
}

struct UnitVariant;

impl<'de> de::VariantAccess<'de> for UnitVariant {
    type Error = AdapterError;
    fn unit_variant(self) -> Result<(), AdapterError> {
        Ok(())
    }
    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
        self,
        _seed: T,
    ) -> Result<T::Value, AdapterError> {
        Err(AdapterError("expected unit variant".into()))
    }
    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, AdapterError> {
        Err(AdapterError("expected unit variant".into()))
    }
    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, AdapterError> {
        Err(AdapterError("expected unit variant".into()))
    }
}

struct EnumDe<'d> {
    variant: &'d str,
    value: NodeDe<'d>,
}

impl<'de, 'd> de::EnumAccess<'de> for EnumDe<'d>
where
    'd: 'de,
{
    type Error = AdapterError;
    type Variant = EnumDe<'d>;
    fn variant_seed<V: de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), AdapterError> {
        let v = seed.deserialize(StrDe(self.variant))?;
        Ok((v, self))
    }
}

impl<'de, 'd> de::VariantAccess<'de> for EnumDe<'d>
where
    'd: 'de,
{
    type Error = AdapterError;
    fn unit_variant(self) -> Result<(), AdapterError> {
        if self.value.node.is_null() {
            Ok(())
        } else {
            Err(AdapterError("unit variant must not carry a value".into()))
        }
    }
    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, AdapterError> {
        seed.deserialize(self.value)
    }
    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        de::Deserializer::deserialize_seq(self.value, visitor)
    }
    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, AdapterError> {
        de::Deserializer::deserialize_map(self.value, visitor)
    }
}

fn from_doc<T: DeserializeOwned>(node: fh_data::NodeView<'_>) -> Result<T, DecodeError> {
    T::deserialize(NodeDe { node }).map_err(|e| DecodeError::Other(e.to_string()))
}

impl<'de, T: DeserializeOwned> Decode<'de> for Serde<T> {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError> {
        let doc = fh_data::decode(src).map_err(DecodeError::FhBin)?;
        from_doc(doc.root()).map(Serde)
    }
}

impl<T: DeserializeOwned> DecodeOwned for Serde<T> {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError> {
        let doc = fh_data::decode(&src).map_err(DecodeError::FhBin)?;
        from_doc(doc.root()).map(Serde)
    }

    fn decode_owned_payload(src: OwnedPayload) -> Result<Self, DecodeError> {
        let doc = fh_data::decode(src.as_slice()).map_err(DecodeError::FhBin)?;
        from_doc(doc.root()).map(Serde)
    }
}

// Keep adapters referenced.
#[allow(dead_code)]
fn _rpc_err_ref(e: RpcError) -> StatusCode {
    e.code()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{Decode, Encode};

    fn enc<T: serde::Serialize>(v: &T) -> Result<Vec<u8>, RpcError> {
        let mut out = Vec::new();
        Serde(v).encode(&mut out).map_err(|e| {
            RpcError::local_message(
                crate::error::StatusCode::InvalidArgument,
                format!("encode failed: {e}"),
            )
        })?;
        Ok(out)
    }

    fn dec<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, DecodeError> {
        Serde::<T>::decode(bytes).map(|s| s.0)
    }

    #[test]
    fn unsigned_validation_rejects_lossy_values() {
        // u64 > i64::MAX cannot be represented by FhBin's signed integers.
        assert!(enc(&u64::MAX).is_err());
        assert!(enc(&(i64::MAX as u64)).is_ok());
        assert_eq!(
            dec::<u64>(&enc(&(i64::MAX as u64)).unwrap()).unwrap(),
            i64::MAX as u64
        );

        // Negative, fractional and out-of-range values must not truncate.
        let neg = enc(&-1i64).unwrap();
        assert!(dec::<u64>(&neg).is_err());
        assert!(dec::<u8>(&neg).is_err());
        let frac = enc(&1.5f64).unwrap();
        assert!(dec::<u64>(&frac).is_err());
        assert!(dec::<u32>(&frac).is_err());
        assert_eq!(dec::<u64>(&enc(&3.0f64).unwrap()).unwrap(), 3);
        let big = enc(&256u16).unwrap();
        assert!(dec::<u8>(&big).is_err());
        assert_eq!(dec::<u16>(&big).unwrap(), 256);
        let wide = enc(&65000u32).unwrap();
        assert!(dec::<u8>(&wide).is_err());
        // Signed integer narrowing must reject out-of-range values too.
        let big_i = enc(&300i64).unwrap();
        assert!(dec::<i8>(&big_i).is_err());
        assert!(dec::<i16>(&big_i).is_ok());
        let neg_big = enc(&-200i64).unwrap();
        assert!(dec::<i8>(&neg_big).is_err());
        let frac_i = enc(&2.5f64).unwrap();
        assert!(dec::<i64>(&frac_i).is_err());
        assert!(dec::<i8>(&frac_i).is_err());
        assert_eq!(dec::<i8>(&enc(&-7i8).unwrap()).unwrap(), -7);
    }

    #[test]
    fn char_requires_exactly_one_scalar_value() {
        let one = enc(&'a').unwrap();
        assert_eq!(dec::<char>(&one).unwrap(), 'a');
        let multi = enc(&"ab").unwrap();
        assert!(dec::<char>(&multi).is_err());
        let empty = enc(&"").unwrap();
        assert!(dec::<char>(&empty).is_err());
        let unicode = enc(&"世").unwrap();
        assert_eq!(dec::<char>(&unicode).unwrap(), '世');
    }

    #[test]
    fn map_keys_roundtrip_for_numeric_bool_and_enum_keys() {
        use std::collections::BTreeMap;
        let mut numeric: BTreeMap<u64, String> = BTreeMap::new();
        numeric.insert(0, "zero".into());
        numeric.insert(42, "answer".into());
        numeric.insert(i64::MAX as u64, "max".into());
        let bytes = enc(&numeric).unwrap();
        assert_eq!(dec::<BTreeMap<u64, String>>(&bytes).unwrap(), numeric);

        let mut bools: BTreeMap<bool, i32> = BTreeMap::new();
        bools.insert(true, 1);
        bools.insert(false, 0);
        let bytes = enc(&bools).unwrap();
        assert_eq!(dec::<BTreeMap<bool, i32>>(&bytes).unwrap(), bools);

        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, PartialOrd, Ord, Debug)]
        enum K {
            A,
            B,
        }
        let mut enums: BTreeMap<K, u8> = BTreeMap::new();
        enums.insert(K::A, 1);
        enums.insert(K::B, 2);
        let bytes = enc(&enums).unwrap();
        assert_eq!(dec::<BTreeMap<K, u8>>(&bytes).unwrap(), enums);

        // u64 map keys follow the same signed-range restriction as values.
        let mut too_big: BTreeMap<u64, u8> = BTreeMap::new();
        too_big.insert(u64::MAX, 1);
        assert!(enc(&too_big).is_err());
    }

    #[test]
    fn unit_and_enum_shapes_are_validated() {
        let bytes = enc(&()).unwrap();
        dec::<()>(&bytes).unwrap();
        let non_null = enc(&1i64).unwrap();
        assert!(dec::<()>(&non_null).is_err());

        #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
        enum E {
            A(u8),
        }
        // Manually build {"A":1,"B":2} and ensure extra enum entries fail.
        let mut b = fh_data::DocBuilder::new();
        b.begin_object().unwrap();
        b.key(b"A").unwrap();
        b.int(1).unwrap();
        b.key(b"B").unwrap();
        b.int(2).unwrap();
        b.end_object().unwrap();
        let doc = b.finish().unwrap();
        let mut raw = Vec::new();
        doc.encode_fhbin_into(&mut raw).unwrap();
        assert!(dec::<E>(&raw).is_err());
        let good = enc(&E::A(7)).unwrap();
        assert_eq!(dec::<E>(&good).unwrap(), E::A(7));
    }

    #[test]
    fn unit_enum_variant_rejects_non_null_payload() {
        #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
        enum Mode {
            Off,
            On(i64),
        }
        assert_eq!(dec::<Mode>(&enc(&Mode::Off).unwrap()).unwrap(), Mode::Off);
        let mut b = fh_data::DocBuilder::new();
        b.begin_object().unwrap();
        b.key(b"Off").unwrap();
        b.int(123).unwrap();
        b.end_object().unwrap();
        let doc = b.finish().unwrap();
        let mut raw = Vec::new();
        doc.encode_fhbin_into(&mut raw).unwrap();
        assert!(dec::<Mode>(&raw).is_err());
    }
}
