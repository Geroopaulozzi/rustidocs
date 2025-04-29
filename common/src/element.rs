use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Element {
    String(String),
    Integer(i32),
    ErrorType(String),
    List(Vec<Element>),
    Set(BTreeSet<Element>),
    Binary(Vec<u8>), //god help us if we need this
}

pub fn new_error(error_message: String) -> Element {
    let mut error_code = "-".to_string();
    error_code.push_str(error_message.as_str());
    Element::ErrorType(error_code)
}


