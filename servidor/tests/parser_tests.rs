use servidor::parser::{parse_frame, Frame};

#[test]
fn simple_string() {
    let mut buf = b"+PONG\r\n".to_vec();
    let f = parse_frame(&mut buf).unwrap().unwrap();
    assert_eq!(f, Frame::SimpleString("PONG".into()));
    assert!(buf.is_empty());
}

#[test]
fn bulk_string() {
    let mut buf = b"$5\r\nhello\r\n".to_vec();
    let f = parse_frame(&mut buf).unwrap().unwrap();
    assert_eq!(f, Frame::BulkString(Some(b"hello".to_vec())));
}

#[test]
fn array_of_bulk() {
    let mut buf = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n".to_vec();
    let f = parse_frame(&mut buf).unwrap().unwrap();
    match f {
        Frame::Array(Some(items)) => {
            assert_eq!(items.len(), 2);
        }
        _ => panic!("Expected Array"),
    }
}
