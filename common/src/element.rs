use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};

#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Element {
    RedisString(String),
    Integer(i32),
    ErrorType(String),
    List(Vec<Element>),
    Set(HashSet<Element>),
    Binary(Vec<u8>),
}

impl fmt::Display for Element {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Element::RedisString(s) => write!(f, "{}", s),
            Element::Integer(i) => write!(f, "{}", i),
            Element::ErrorType(s) => write!(f, "-{}", s),
            Element::List(list) => {
                let elements: Vec<String> =
                    list.iter().map(|element| element.to_string()).collect();
                write!(f, "[{}]", elements.join(", "))
            }
            Element::Set(set) => write!(f, "{:?}", set),
            Element::Binary(b) => write!(f, "{:?}", b),
        }
    }
}

impl Hash for Element {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Element::RedisString(s) => {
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
                let mut hashes: Vec<u64> = set
                    .iter()
                    .map(|e| {
                        let mut h = DefaultHasher::new();
                        e.hash(&mut h);
                        h.finish()
                    })
                    .collect();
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
