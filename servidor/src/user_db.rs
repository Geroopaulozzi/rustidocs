use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use common::errors::Error;
use common::errors::Error::{
    CouldntReadFile, CouldntWriteFile, HashFailed, IncorrectPassword, MalformedHash,
    StringCouldntBeParsed, UserAlreadyInUse, UserNotFound,
};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
#[derive(Clone)]
pub struct UserDatabase {
    users: HashMap<String, String>, // aca irian acomodados, primero el username y luego el hash mas el salt que se requiere para que sea seguro
}

impl UserDatabase {
    pub fn new() -> Self {
        Self {
            users: HashMap::new(),
        }
    }

    pub fn register_user(&mut self, username: &str, password: &str) -> Result<(), Error> {
        if self.users.contains_key(username) {
            return Err(UserAlreadyInUse);
        }

        let salt = SaltString::generate(&mut OsRng);
        let argon2 = Argon2::default();

        let hash = argon2
            .hash_password(password.as_bytes(), &salt)
            .map_err(|_| HashFailed)?
            .to_string();

        self.users.insert(username.to_string(), hash);
        Ok(())
    }

    pub fn verify_password(&self, username: &str, password: &str) -> Result<(), Error> {
        let Some(stored_hash) = self.users.get(username) else {
            return Err(UserNotFound);
        };

        let parsed_hash = PasswordHash::new(stored_hash).map_err(|_| MalformedHash)?;

        Argon2::default()
            .verify_password(password.as_bytes(), &parsed_hash)
            .map_err(|_| IncorrectPassword)?;

        Ok(())
    }

    pub fn dump(&self, file: &mut File) -> Result<(), Error> {
        let length = self.users.len() as u32;
        file.write(&length.to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;

        for (username, password_hash) in &self.users {
            let username_length = (username.len() as u32).to_le_bytes();
            file.write(&username_length).map_err(|_| CouldntWriteFile)?;
            file.write(username.as_bytes())
                .map_err(|_| CouldntWriteFile)?;
            let password_hash_length = (password_hash.len() as u32).to_le_bytes();
            file.write(&password_hash_length)
                .map_err(|_| CouldntWriteFile)?;
            file.write(password_hash.as_bytes())
                .map_err(|_| CouldntWriteFile)?;
        }
        Ok(())
    }

    pub fn load(file: &mut File) -> Result<UserDatabase, Error> {
        let mut users: HashMap<String, String> = HashMap::new();
        let mut length_buffer = [0u8; 4];
        file.read_exact(&mut length_buffer)
            .map_err(|_| CouldntReadFile)?;
        let length = u32::from_le_bytes(length_buffer);
        for _ in 0..length {
            let mut username_length_buffer = [0u8; 4];
            file.read_exact(&mut username_length_buffer)
                .map_err(|_| CouldntReadFile)?;

            let username_length = u32::from_le_bytes(username_length_buffer);
            let mut username_buffer = vec![0u8; username_length as usize];
            file.read_exact(&mut username_buffer)
                .map_err(|_| CouldntReadFile)?;
            let username = String::from_utf8(username_buffer).map_err(|_| StringCouldntBeParsed)?;

            let mut password_hash_length_buffer = [0u8; 4];
            file.read_exact(&mut password_hash_length_buffer)
                .map_err(|_| CouldntReadFile)?;
            let password_hash_length = u32::from_le_bytes(password_hash_length_buffer);
            let mut password_hash_buffer = vec![0u8; password_hash_length as usize];
            file.read_exact(&mut password_hash_buffer)
                .map_err(|_| CouldntReadFile)?;
            let password_hash =
                String::from_utf8(password_hash_buffer).map_err(|_| StringCouldntBeParsed)?;
            users.insert(username, password_hash);
        }
        Ok(UserDatabase { users })
    }
}

impl Default for UserDatabase {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_register_and_verify() {
        let mut db = UserDatabase::new();
        assert!(db.register_user("Tania", "password123").is_ok());
        assert!(db.verify_password("Tania", "password123").is_ok());
        assert!(db.verify_password("Tania", "wrongpass").is_err());
        assert!(db.register_user("Tania", "zzzzz").is_err());
        assert!(db.verify_password("Gero", "nopass").is_err());
    }

    #[test]
    fn dump_and_load() {
        let mut db_dump = UserDatabase::new();

        db_dump.register_user("Ale", "password123").unwrap();
        db_dump.register_user("Rodrigo", "qwerty123").unwrap();

        let mut file = File::create("/tmp/dump_load_user_db").unwrap();
        let mut readable_file = File::open("/tmp/dump_load_user_db").unwrap();

        db_dump.dump(&mut file).unwrap();

        let db_load = UserDatabase::load(&mut readable_file).unwrap();

        assert_eq!(db_dump.users.len(), db_load.users.len());
        assert!(db_load.verify_password("Ale", "password123").is_ok());
        assert!(db_load.verify_password("Ale", "asdasd").is_err());
        assert!(db_load.verify_password("Rodrigo", "qwerty123").is_ok());
        assert!(db_load.verify_password("Rodrigo", "asdasdads").is_err());
    }
}
