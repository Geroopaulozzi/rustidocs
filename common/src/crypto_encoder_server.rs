use crate::errors::Error;
use age::secrecy::SecretString;
use age::x25519::Recipient;
use age::encrypt_and_armor;
use rand::distributions::Alphanumeric;
use rand::{Rng, thread_rng};
use std::io::{Read, Write};
use std::iter;
use std::str::FromStr;

#[allow(dead_code)]
pub struct CryptographicEncoderServer {
    my_symmetric_pass: String,
    user_public_key: Recipient,
}
#[allow(dead_code)]
impl CryptographicEncoderServer {
    pub fn new(user_public_key: String) -> Result<CryptographicEncoderServer, Error> {
        let user_public_key = Recipient::from_str(user_public_key.as_str())
            .map_err(|_| Error::CouldNotCreateCryptoEncoder)?;
        let my_symmetric_pass = CryptographicEncoderServer::random_string();

        Ok(CryptographicEncoderServer {
            my_symmetric_pass,
            user_public_key,
        })
    }

    pub fn asymmetric_encrypt(&self, string: String) -> Result<String, Error> {
        match encrypt_and_armor(&self.user_public_key, string.as_bytes()) {
            Ok(encrypted) => Ok(encrypted),
            Err(_) => Err(Error::EncryptFailed),
        }
    }

    pub fn encrypt(&self, string: String) -> Result<Vec<u8>, Error> {
        let secret_key = SecretString::from(self.my_symmetric_pass.to_owned());
        let encryptor = age::Encryptor::with_user_passphrase(secret_key);
        let mut encrypted = vec![];
        let mut writer = encryptor
            .wrap_output(&mut encrypted)
            .map_err(|_| Error::DecryptFailed)?;
        writer
            .write_all(string.as_bytes())
            .map_err(|_| Error::DecryptFailed)?;
        writer.finish().map_err(|_| Error::DecryptFailed)?;
        Ok(encrypted)
    }

    pub fn decrypt(&self, encrypted: Vec<u8>) -> Result<String, Error> {
        let secret_key = SecretString::from(self.my_symmetric_pass.to_owned());
        let decryptor = age::Decryptor::new(&encrypted[..]).map_err(|_| Error::DecryptFailed)?;

        let mut decrypted = vec![];
        let mut reader = decryptor
            .decrypt(iter::once(&age::scrypt::Identity::new(secret_key) as _))
            .map_err(|_| Error::DecryptFailed)?;
        _ = reader
            .read_to_end(&mut decrypted)
            .map_err(|_| Error::DecryptFailed)?;

        Ok(String::from_utf8_lossy(&decrypted).to_string())
    }

    pub fn get_symmetric_key(&self) -> String {
        self.my_symmetric_pass.to_owned()
    }
    fn random_string() -> String {
        thread_rng()
            .sample_iter(&Alphanumeric)
            .take(255)
            .map(char::from)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto_encoder_client::CryptographicEncoderClient;
    use crate::element::Element;
    use crate::element::Element::RedisString;
    use crate::parser::parse_element;
    use crate::serializer::serialize_element;
    use std::io::Cursor;
    //use std::net::{Shutdown, TcpListener, TcpStream};
    //use std::str::FromStr;
    //use std::thread;
    #[test]
    fn emulating_cryptographic_handshake_and_message() {
        //1) obtengo la key del cliente, despues le voy a mandar la key simetrica del server
        let mut encryptor_client = CryptographicEncoderClient::new();
        let element_key_client =
            Element::RedisString(encryptor_client.get_my_public_key().to_string());
        let serialized_key = serialize_element(&element_key_client);
        let encrypted_client_key_ready_to_send = serialized_key.as_bytes();

        //simulo la obtencion por medio de un socket
        let mut buffer = Vec::new();

        let mut cursor = Cursor::new(encrypted_client_key_ready_to_send);
        let _usize = cursor.read_to_end(&mut buffer).unwrap();

        let client_key_received = parse_element(&mut buffer).unwrap().unwrap();
        let Element::RedisString(key) = client_key_received else {
            panic!()
        };

        //3) creo el servidor
        let encryptor_server = CryptographicEncoderServer::new(key).unwrap();

        let server_key = encryptor_server.get_symmetric_key();
        let element_server_key = Element::RedisString(server_key); //element
        let serialized_server_key = serialize_element(&element_server_key); //serializo
        let server_key_encrypted = encryptor_server
            .asymmetric_encrypt(serialized_server_key)
            .unwrap(); //encripto
        let serialized_server_key_and_ready_to_send = server_key_encrypted.as_bytes(); //envio

        //simulo la obtencion por medio de un socket
        let mut buffer = Vec::new();
        let mut cursor = Cursor::new(serialized_server_key_and_ready_to_send);
        let _usize = cursor.read_to_end(&mut buffer).unwrap(); //obtengo
        let buff_string = String::from_utf8(buffer).unwrap();
        let server_key_received = encryptor_client.asymetric_decrypt(buff_string).unwrap();
        let server_key_parsed = parse_element(&mut server_key_received.into_bytes())
            .unwrap()
            .unwrap();
        let Element::RedisString(server_key) = server_key_parsed else {
            panic!()
        };

        //4) intento enviar un mensaje encriptado con clave simetrica
        encryptor_client.set_server_symmetric_key(server_key);
        let msg_to_string = "hola mundo".to_string();
        let msg_to_element = serialize_element(&RedisString(msg_to_string.clone()));
        let message = encryptor_client.symmetric_encrypt(msg_to_element).unwrap();

        //simulo la obtencion por medio de un socket
        let mut buffer = Vec::new();
        let mut cursor = Cursor::new(message.as_slice());
        let _usize = cursor.read_to_end(&mut buffer).unwrap();
        print!("{:?}", buffer);
        let message_received = encryptor_server.decrypt(buffer).unwrap();
        let message_received = parse_element(&mut message_received.into_bytes())
            .unwrap()
            .unwrap();
        let Element::RedisString(message) = message_received else {
            panic!()
        };

        assert_eq!(message, msg_to_string);
    }
}
