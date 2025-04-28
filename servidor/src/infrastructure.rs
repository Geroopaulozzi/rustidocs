use std::collections::HashMap;
use std::hash::Hash;
use common::element::*;
use common::element::Element::String;


pub struct Infrastructure {
    dict: HashMap<String, Element>,
}

impl Infrastructure {
    pub fn new() -> Infrastructure {
        let mut dict :HashMap<String,Element> = HashMap::new();
        Infrastructure { dict }
    }

    pub fn insert(&mut self, key: String, value: Element) {
        self.dict.insert(key, value);
    }

}