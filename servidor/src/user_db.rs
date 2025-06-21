use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use argon2::password_hash::{rand_core::OsRng, SaltString};
use std::collections::HashMap;

use common::errors::Error;
use common::errors::Error::{UserAlreadyInUse, HashFailed, UserNotFound, MalformedHash, IncorrectPassword};

/// Representa una base de datos simple en memoria con usuarios.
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
            .map_err(|_| HashFailed)?.to_string();
            

        self.users.insert(username.to_string(), hash);
        Ok(())
    }

    
    pub fn verify_password(&self, username: &str, password: &str) -> Result<(), Error> {
        let Some(stored_hash) = self.users.get(username) else {
            return Err(UserNotFound);
        };

        let parsed_hash = PasswordHash::new(stored_hash)
            .map_err(|_| MalformedHash
            )?;

        Argon2::default()
            .verify_password(password.as_bytes(), &parsed_hash)
            .map_err(|_| IncorrectPassword)?;
        
        Ok(())
    }
    
    
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_register_and_verify() {
        let mut db = UserDatabase::new();
        assert!(db.register_user("alice", "password123").is_ok());
        assert!(db.verify_password("alice", "password123").is_ok());
        assert!(db.verify_password("alice", "wrongpass").is_err());
        assert!(db.register_user("alice", "otra").is_err());
        assert!(db.verify_password("bob", "nopass").is_err());
    }
}
