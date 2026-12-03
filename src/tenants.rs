use std::collections::BTreeMap;
use std::error::Error;

/// One API key for each tenant. Tenant id `local` is `SHERIFF_API_KEY`.
#[derive(Clone)]
pub(crate) struct Tenants {
    entries: Vec<Credential>,
}

#[derive(Clone)]
struct Credential {
    id: String,
    key: String,
}

const LOCAL_ID: &str = "local";

impl Tenants {
    pub(crate) fn parse(local_key: String, extra: Option<&str>) -> Result<Self, Box<dyn Error>> {
        if local_key.trim().is_empty() {
            return Err("SHERIFF_API_KEY is required".into());
        }
        let mut entries = vec![Credential {
            id: LOCAL_ID.to_owned(),
            key: local_key,
        }];
        if let Some(raw) = extra {
            entries.extend(extra_credentials(raw)?);
        }
        reject_shared_keys(&entries)?;
        Ok(Self { entries })
    }

    /// Compares the presented token with every configured key.
    pub(crate) fn authenticate(&self, presented: &str) -> Option<String> {
        let mut found = None;
        for entry in &self.entries {
            if keys_match(presented, &entry.key) {
                found = Some(entry.id.clone());
            }
        }
        found
    }
}

fn extra_credentials(raw: &str) -> Result<Vec<Credential>, Box<dyn Error>> {
    let mut entries = Vec::new();
    for (id, key) in tenant_map(raw)? {
        entries.push(credential(id, key)?);
    }
    Ok(entries)
}

fn tenant_map(raw: &str) -> Result<BTreeMap<String, String>, Box<dyn Error>> {
    serde_json::from_str(raw)
        .map_err(|_| "SHERIFF_TENANTS must be a JSON object of tenant id to API key".into())
}

fn credential(id: String, key: String) -> Result<Credential, Box<dyn Error>> {
    if id.is_empty() {
        return Err("a tenant id must not be empty".into());
    }
    if id == LOCAL_ID {
        return Err("tenant id local is reserved for SHERIFF_API_KEY".into());
    }
    if !tenant_id_ok(&id) {
        return Err(format!("tenant id {id} must use letters, digits, _, or -").into());
    }
    if key.trim().is_empty() {
        return Err(format!("tenant {id} needs an API key").into());
    }
    Ok(Credential { id, key })
}

fn tenant_id_ok(id: &str) -> bool {
    let mut chars = id.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    chars.all(id_char)
}

fn id_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
}

fn reject_shared_keys(entries: &[Credential]) -> Result<(), Box<dyn Error>> {
    for (index, entry) in entries.iter().enumerate() {
        for other in entries.iter().skip(index + 1) {
            if keys_match(&entry.key, &other.key) {
                return Err(
                    format!("tenants {} and {} share an API key", entry.id, other.id).into(),
                );
            }
        }
    }
    Ok(())
}

fn keys_match(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= *a ^ *b;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Tenants {
        Tenants::parse(
            "local-key".to_owned(),
            Some(r#"{"acme":"acme-key","beta":"beta-key"}"#),
        )
        .unwrap()
    }

    fn rejection(extra: Option<&str>) -> String {
        match Tenants::parse("local-key".to_owned(), extra) {
            Err(err) => err.to_string(),
            Ok(_) => panic!("expected the tenant map to be rejected"),
        }
    }

    #[test]
    fn sheriff_api_key_authenticates_as_local() {
        assert_eq!(sample().authenticate("local-key").as_deref(), Some("local"));
    }

    #[test]
    fn a_second_tenant_authenticates_as_its_own_id() {
        let tenants = sample();
        assert_eq!(tenants.authenticate("acme-key").as_deref(), Some("acme"));
        assert_eq!(tenants.authenticate("beta-key").as_deref(), Some("beta"));
    }

    #[test]
    fn a_key_authenticates_as_only_one_tenant() {
        let tenants = sample();
        assert_eq!(tenants.authenticate("acme-key").as_deref(), Some("acme"));
        assert_ne!(tenants.authenticate("acme-key").as_deref(), Some("local"));
        assert_ne!(tenants.authenticate("local-key").as_deref(), Some("acme"));
        assert_eq!(tenants.authenticate("nope"), None);
        assert_eq!(tenants.authenticate("acme-kez"), None);
    }

    #[test]
    fn missing_extra_tenants_leave_only_local() {
        let tenants = Tenants::parse("local-key".to_owned(), None).unwrap();
        assert_eq!(tenants.authenticate("local-key").as_deref(), Some("local"));
        assert_eq!(tenants.authenticate("acme-key"), None);
    }

    #[test]
    fn an_empty_local_key_is_rejected() {
        let message = match Tenants::parse("   ".to_owned(), None) {
            Err(err) => err.to_string(),
            Ok(_) => panic!("expected an empty SHERIFF_API_KEY to be rejected"),
        };
        assert!(message.contains("SHERIFF_API_KEY"));
    }

    #[test]
    fn shared_api_keys_are_rejected() {
        let message = rejection(Some(r#"{"acme":"local-key"}"#));
        assert!(message.contains("local"));
        assert!(message.contains("acme"));
        let message = rejection(Some(r#"{"acme":"same-key","beta":"same-key"}"#));
        assert!(message.contains("acme"));
        assert!(message.contains("beta"));
    }

    #[test]
    fn tenant_id_local_is_reserved() {
        let message = rejection(Some(r#"{"local":"other-key"}"#));
        assert!(message.contains("local"));
    }

    #[test]
    fn a_tenant_id_must_be_a_token() {
        for raw in [
            r#"{"":"key"}"#,
            r#"{"-acme":"key"}"#,
            r#"{"ac me":"key"}"#,
            r#"{"acme!":"key"}"#,
        ] {
            assert!(
                Tenants::parse("local-key".to_owned(), Some(raw)).is_err(),
                "{raw}"
            );
        }
        let tenants = Tenants::parse(
            "local-key".to_owned(),
            Some(r#"{"Acme_1":"other-key","9a":"digit-key"}"#),
        )
        .unwrap();
        assert_eq!(tenants.authenticate("other-key").as_deref(), Some("Acme_1"));
        assert_eq!(tenants.authenticate("digit-key").as_deref(), Some("9a"));
    }

    #[test]
    fn an_empty_tenant_key_is_rejected() {
        let message = rejection(Some(r#"{"acme":"  "}"#));
        assert!(message.contains("acme"));
    }

    #[test]
    fn a_key_is_not_trimmed() {
        let tenants =
            Tenants::parse("local-key".to_owned(), Some(r#"{"acme":" acme-key "}"#)).unwrap();
        assert_eq!(tenants.authenticate(" acme-key ").as_deref(), Some("acme"));
        assert_eq!(tenants.authenticate("acme-key"), None);
    }

    #[test]
    fn a_bad_tenant_map_is_rejected() {
        for raw in ["acme=key", r#"["acme"]"#, r#"{"acme":1}"#, ""] {
            let message = rejection(Some(raw));
            assert!(message.contains("SHERIFF_TENANTS"), "{raw} -> {message}");
        }
        let tenants = Tenants::parse("local-key".to_owned(), Some("{}")).unwrap();
        assert_eq!(tenants.authenticate("local-key").as_deref(), Some("local"));
    }

    #[test]
    fn keys_match_compares_every_byte() {
        assert!(keys_match("abc", "abc"));
        assert!(!keys_match("abc", "abd"));
        assert!(!keys_match("abc", "abcd"));
    }
}
