use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::collections::hash_map::DefaultHasher;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Element {
    String(String),
    Integer(i32),
    ErrorType(String),
    List(Vec<Element>),
    Set(HashSet<Element>),
    Binary(Vec<u8>),
}

pub fn new_error(error_message: String) -> Element {
    let mut error_code = "-".to_string();
    error_code.push_str(&error_message);
    Element::ErrorType(error_code)
}

impl Hash for Element {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Element::String(s) => {
                state.write_u8(0);
                s.hash(state);
            }
            Element::Integer(i) => {
                state.write_u8(1);
                i.hash(state);
            }
            Element::ErrorType(e) => {
                state.write_u8(2);
                e.hash(state);
            }
            Element::List(v) => {
                state.write_u8(3);
                v.hash(state);
            }
            Element::Set(set) => {
                state.write_u8(4);
                let mut hashes: Vec<u64> = set.iter().map(|e| {
                    let mut h = DefaultHasher::new();
                    e.hash(&mut h);
                    h.finish()
                }).collect();
                hashes.sort_unstable();
                for h in hashes {
                    state.write(&h.to_ne_bytes());
                }
            }
            Element::Binary(b) => {
                state.write_u8(5);
                b.hash(state);
            }
        }
    }
}