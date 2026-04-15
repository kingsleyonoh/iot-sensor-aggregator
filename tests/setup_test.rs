//! Tests for the setup binary's data generation logic.
//!
//! Tests API key generation format and argon2 hashing. The actual
//! database operations are tested by running the binary against
//! a real database (E2E), but the pure logic is tested here.

/// Test that `generate_api_key` in setup binary produces the right format.
/// Since the functions are in the binary (not the lib), we test the
/// same logic inline here.
mod api_key_tests {
    use argon2::password_hash::rand_core::OsRng;
    use argon2::password_hash::SaltString;
    use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};

    /// Generate an API key with the `iot_sk_` prefix + 32 hex chars.
    fn generate_api_key() -> String {
        use rand::RngExt;
        let mut rng = rand::rng();
        let mut hex = String::with_capacity(32);
        for _ in 0..16 {
            let byte: u8 = rng.random();
            hex.push_str(&format!("{byte:02x}"));
        }
        format!("iot_sk_{hex}")
    }

    /// Hash an API key with argon2.
    fn hash_api_key(api_key: &str) -> String {
        let salt = SaltString::generate(&mut OsRng);
        let argon2 = Argon2::default();
        argon2
            .hash_password(api_key.as_bytes(), &salt)
            .expect("hash failed")
            .to_string()
    }

    #[test]
    fn api_key_has_correct_prefix() {
        let key = generate_api_key();
        assert!(
            key.starts_with("iot_sk_"),
            "Key should start with iot_sk_, got: {key}"
        );
    }

    #[test]
    fn api_key_has_correct_length() {
        let key = generate_api_key();
        // "iot_sk_" = 7 chars + 32 hex chars = 39 total
        assert_eq!(
            key.len(),
            39,
            "Key should be 39 chars, got {} (key: {key})",
            key.len()
        );
    }

    #[test]
    fn api_key_hex_portion_is_valid_hex() {
        let key = generate_api_key();
        let hex_part = &key[7..];
        assert_eq!(hex_part.len(), 32);
        assert!(
            hex_part.chars().all(|c| c.is_ascii_hexdigit()),
            "Hex portion should be valid hex, got: {hex_part}"
        );
    }

    #[test]
    fn api_keys_are_unique() {
        let key1 = generate_api_key();
        let key2 = generate_api_key();
        assert_ne!(key1, key2, "Two generated keys should differ");
    }

    #[test]
    fn hashed_key_is_valid_argon2() {
        let key = generate_api_key();
        let hash = hash_api_key(&key);
        // Should parse as a valid argon2 password hash
        let parsed = PasswordHash::new(&hash);
        assert!(parsed.is_ok(), "Hash should be valid argon2 format");
    }

    #[test]
    fn hashed_key_verifies_correctly() {
        let key = generate_api_key();
        let hash = hash_api_key(&key);
        let parsed = PasswordHash::new(&hash).expect("parse hash");
        let argon2 = Argon2::default();
        assert!(
            argon2.verify_password(key.as_bytes(), &parsed).is_ok(),
            "Password should verify against its own hash"
        );
    }

    #[test]
    fn wrong_key_does_not_verify() {
        let key = generate_api_key();
        let hash = hash_api_key(&key);
        let parsed = PasswordHash::new(&hash).expect("parse hash");
        let argon2 = Argon2::default();
        assert!(
            argon2
                .verify_password(b"wrong_key", &parsed)
                .is_err(),
            "Wrong key should not verify"
        );
    }
}
