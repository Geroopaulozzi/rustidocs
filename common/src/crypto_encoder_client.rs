use std::io::{Read, Write};
use std::iter;

use crate::errors::Error;
use crate::errors::Error::DecryptFailed;
use age::secrecy::SecretString;
use age::x25519::{Identity, Recipient};
use age::{decrypt, encrypt_and_armor};

#[allow(dead_code)]
pub struct CryptographicEncoderClient {
    my_public_key: Recipient,
    my_private_key: Identity,
    server_symmetric_key: Option<String>,
}
#[allow(dead_code)]
impl CryptographicEncoderClient {
    pub fn new() -> CryptographicEncoderClient {
        let my_private_key = Identity::generate();
        let my_public_key = my_private_key.to_public();

        CryptographicEncoderClient {
            my_public_key,
            my_private_key,
            server_symmetric_key: None,
        }
    }

    pub fn asymmetric_encrypt(string: String, public_key: Recipient) -> Result<String, Error> {
        match encrypt_and_armor(&public_key, string.as_bytes()) {
            Ok(encrypted) => Ok(encrypted),
            Err(_) => Err(Error::EncryptFailed),
        }
    }

    pub fn asymetric_decrypt(&self, encrypted_string: String) -> Result<String, Error> {
        let key = self.my_private_key.clone();
        match decrypt(&key, encrypted_string.as_bytes()) {
            Ok(decrypted) => {
                let string = String::from_utf8(decrypted).map_err(|_| DecryptFailed)?;
                Ok(string)
            }
            Err(_) => Err(DecryptFailed),
        }
    }

    pub fn get_my_public_key(&self) -> Recipient {
        self.my_public_key.clone()
    }

    pub fn set_server_symmetric_key(&mut self, server_symmetric_key: String) {
        self.server_symmetric_key = Some(server_symmetric_key);
    }

    pub fn symmetric_encrypt(&self, string: String) -> Result<Vec<u8>, Error> {
        if let Some(symmetric_key) = self.server_symmetric_key.clone() {
            let secret_key = SecretString::from(symmetric_key.to_owned());
            let encryptor = age::Encryptor::with_user_passphrase(secret_key);
            let mut encrypted = vec![];
            let mut writer = encryptor
                .wrap_output(&mut encrypted)
                .map_err(|_| DecryptFailed)?;
            writer
                .write_all(string.as_bytes())
                .map_err(|_| DecryptFailed)?;
            writer.finish().map_err(|_| DecryptFailed)?;
            Ok(encrypted)
        } else {
            Err(Error::EncryptFailed)
        }
    }

    pub fn symmetric_decrypt(&self, encrypted: Vec<u8>) -> Result<String, Error> {
        if let Some(symmetric_key) = self.server_symmetric_key.clone() {
            let secret_key = SecretString::from(symmetric_key.to_owned());
            let decryptor = age::Decryptor::new(&encrypted[..]).map_err(|_| DecryptFailed)?;

            let mut decrypted = vec![];
            let mut reader = decryptor
                .decrypt(iter::once(&age::scrypt::Identity::new(secret_key) as _))
                .map_err(|_| DecryptFailed)?;
            _ = reader
                .read_to_end(&mut decrypted)
                .map_err(|_| DecryptFailed)?;

            Ok(String::from_utf8_lossy(&decrypted).to_string())
        } else {
            Err(DecryptFailed)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encrypt_and_decrypt() {
        let crypto_encoder = CryptographicEncoderClient::new();

        let string = String::from("hello world");
        let encrypted = CryptographicEncoderClient::asymmetric_encrypt(
            string.clone(),
            crypto_encoder.get_my_public_key(),
        )
        .unwrap();
        let unencrpyted = crypto_encoder.asymetric_decrypt(encrypted.clone()).unwrap();

        assert_eq!(string, unencrpyted);
    }

    #[test]
    fn encrypt_decrypt_server_client() {}
}
