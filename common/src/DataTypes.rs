use std::collections::HashSet;

pub enum DataTypes {
    String(String),
    List(Vec<Vec<u8>>),
    Set(HashSet<Vec<u8>>),
}
