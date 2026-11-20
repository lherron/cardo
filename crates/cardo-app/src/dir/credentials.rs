//! In-memory credentials, owned by the launch that received them.
use super::lock;
use cardo_runtime::wire3::{CredentialResolver, ModuleIdentity};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub(crate) struct Credentials(Arc<Mutex<BTreeMap<String, (ModuleIdentity, Option<u32>)>>>);

pub(crate) struct Credential {
    value: String,
    credentials: Credentials,
}

impl Credentials {
    pub(crate) fn issue(
        &self,
        config: &mut Value,
        identity: &ModuleIdentity,
        pid: Option<u32>,
    ) -> Credential {
        let value = uuid::Uuid::new_v4().to_string();
        lock(&self.0).insert(value.clone(), (identity.clone(), pid));
        config["credential"] = json!(value);
        config["identity"] = json!(identity);
        Credential {
            value,
            credentials: self.clone(),
        }
    }

    pub(crate) fn resolver(&self) -> CredentialResolver {
        let credentials = self.clone();
        Arc::new(move |value| {
            let entries = lock(&credentials.0);
            let (identity, pid) = entries.get(value)?;
            pid.is_none_or(super::process::process_alive)
                .then(|| identity.clone())
        })
    }
}

impl Drop for Credential {
    fn drop(&mut self) {
        lock(&self.credentials.0).remove(&self.value);
    }
}
