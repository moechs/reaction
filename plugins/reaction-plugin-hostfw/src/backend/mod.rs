pub(crate) mod nftables;
pub(crate) mod render;

use std::{fmt, sync::Arc};

use crate::{config::TableFamily, list::IpEntry};

pub use nftables::NftablesBackend;
pub use render::RenderedRuleset;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackendInfo {
    pub nftables_available: bool,
    pub legacy_iptables: Option<String>,
}

impl BackendInfo {
    pub fn is_supported(&self) -> bool {
        self.nftables_available && self.legacy_iptables.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyError {
    Read(String),
    Mismatch(String),
}

impl fmt::Display for VerifyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => write!(formatter, "verification read error: {error}"),
            Self::Mismatch(error) => write!(formatter, "verification mismatch: {error}"),
        }
    }
}

impl std::error::Error for VerifyError {}

pub trait Backend: Send + Sync {
    fn preflight(&self) -> Result<BackendInfo, String>;
    fn table_exists(&self, family: TableFamily, name: &str) -> Result<bool, String>;
    fn validate(&self, rendered: &RenderedRuleset) -> Result<(), String>;
    fn apply(&self, rendered: &RenderedRuleset) -> Result<(), String>;
    fn verify(&self, rendered: &RenderedRuleset) -> Result<(), VerifyError>;
    fn verify_structure(&self, rendered: &RenderedRuleset) -> Result<(), VerifyError> {
        self.verify(rendered)
    }
    fn cleanup(&self, rendered: &RenderedRuleset) -> Result<(), String>;
    fn load_sets(
        &self,
        rendered: &RenderedRuleset,
        updates: &[(&str, &[IpEntry])],
    ) -> Result<(), String>;
    #[allow(dead_code)]
    fn load_set(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entries: &[IpEntry],
    ) -> Result<(), String> {
        self.load_sets(rendered, &[(set_name, entries)])
    }
    fn add_element(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entry: IpEntry,
    ) -> Result<(), String>;
    fn delete_element(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entry: IpEntry,
    ) -> Result<(), String>;
}

pub fn default_backend() -> Arc<dyn Backend> {
    Arc::new(NftablesBackend::default())
}

#[cfg(test)]
pub mod mock {
    use std::sync::{Arc, Mutex};

    use crate::{config::TableFamily, list::IpEntry};

    use super::{Backend, BackendInfo, RenderedRuleset, VerifyError};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Call {
        Preflight,
        TableExists,
        Validate,
        Apply,
        Verify,
        Cleanup,
        LoadSet,
        AddElement,
        DeleteElement,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SetCall {
        pub call: Call,
        pub set_name: String,
        pub entries: Vec<IpEntry>,
    }

    #[derive(Clone)]
    pub struct MockBackend {
        info: BackendInfo,
        table_exists: bool,
        validate_error: Option<String>,
        apply_error: Option<String>,
        verify_error: Option<String>,
        verify_read_error: Option<String>,
        cleanup_error: Option<String>,
        load_set_error: Option<String>,
        calls: Arc<Mutex<Vec<Call>>>,
        scripts: Arc<Mutex<Vec<String>>>,
        set_calls: Arc<Mutex<Vec<SetCall>>>,
    }

    impl Default for MockBackend {
        fn default() -> Self {
            Self {
                info: BackendInfo {
                    nftables_available: true,
                    legacy_iptables: None,
                },
                table_exists: false,
                validate_error: None,
                apply_error: None,
                verify_error: None,
                verify_read_error: None,
                cleanup_error: None,
                load_set_error: None,
                calls: Arc::new(Mutex::new(Vec::new())),
                scripts: Arc::new(Mutex::new(Vec::new())),
                set_calls: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl MockBackend {
        pub fn with_info(mut self, info: BackendInfo) -> Self {
            self.info = info;
            self
        }

        pub fn with_table_exists(mut self, exists: bool) -> Self {
            self.table_exists = exists;
            self
        }

        pub fn with_validate_error(mut self, error: impl Into<String>) -> Self {
            self.validate_error = Some(error.into());
            self
        }

        pub fn with_apply_error(mut self, error: impl Into<String>) -> Self {
            self.apply_error = Some(error.into());
            self
        }

        pub fn with_verify_error(mut self, error: impl Into<String>) -> Self {
            self.verify_error = Some(error.into());
            self
        }

        pub fn with_verify_read_error(mut self, error: impl Into<String>) -> Self {
            self.verify_read_error = Some(error.into());
            self
        }

        pub fn with_cleanup_error(mut self, error: impl Into<String>) -> Self {
            self.cleanup_error = Some(error.into());
            self
        }

        pub fn with_load_set_error(mut self, error: impl Into<String>) -> Self {
            self.load_set_error = Some(error.into());
            self
        }

        pub fn calls(&self) -> Vec<Call> {
            self.calls.lock().unwrap().clone()
        }

        pub fn scripts(&self) -> Vec<String> {
            self.scripts.lock().unwrap().clone()
        }

        pub fn set_calls(&self) -> Vec<SetCall> {
            self.set_calls.lock().unwrap().clone()
        }

        fn record(&self, call: Call, script: Option<&RenderedRuleset>) {
            self.calls.lock().unwrap().push(call);
            if let Some(rendered) = script {
                self.scripts.lock().unwrap().push(rendered.script.clone());
            }
        }

        fn record_set(&self, call: Call, set_name: &str, entries: &[IpEntry]) {
            self.calls.lock().unwrap().push(call);
            self.set_calls.lock().unwrap().push(SetCall {
                call,
                set_name: set_name.to_owned(),
                entries: entries.to_vec(),
            });
        }
    }

    impl Backend for MockBackend {
        fn preflight(&self) -> Result<BackendInfo, String> {
            self.record(Call::Preflight, None);
            Ok(self.info.clone())
        }

        fn table_exists(&self, _family: TableFamily, _name: &str) -> Result<bool, String> {
            self.record(Call::TableExists, None);
            Ok(self.table_exists)
        }

        fn validate(&self, rendered: &RenderedRuleset) -> Result<(), String> {
            self.record(Call::Validate, Some(rendered));
            match &self.validate_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }

        fn apply(&self, rendered: &RenderedRuleset) -> Result<(), String> {
            self.record(Call::Apply, Some(rendered));
            match &self.apply_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }

        fn verify(&self, rendered: &RenderedRuleset) -> Result<(), VerifyError> {
            self.record(Call::Verify, Some(rendered));
            if let Some(error) = &self.verify_read_error {
                return Err(VerifyError::Read(error.clone()));
            }
            match &self.verify_error {
                Some(error) => Err(VerifyError::Mismatch(error.clone())),
                None => Ok(()),
            }
        }

        fn cleanup(&self, rendered: &RenderedRuleset) -> Result<(), String> {
            self.record(Call::Cleanup, Some(rendered));
            match &self.cleanup_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }

        fn load_sets(
            &self,
            _rendered: &RenderedRuleset,
            updates: &[(&str, &[IpEntry])],
        ) -> Result<(), String> {
            for (set_name, entries) in updates {
                self.record_set(Call::LoadSet, set_name, entries);
            }
            match &self.load_set_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }

        fn load_set(
            &self,
            rendered: &RenderedRuleset,
            set_name: &str,
            entries: &[IpEntry],
        ) -> Result<(), String> {
            self.load_sets(rendered, &[(set_name, entries)])
        }

        fn add_element(
            &self,
            _rendered: &RenderedRuleset,
            set_name: &str,
            entry: IpEntry,
        ) -> Result<(), String> {
            self.record_set(Call::AddElement, set_name, &[entry]);
            Ok(())
        }

        fn delete_element(
            &self,
            _rendered: &RenderedRuleset,
            set_name: &str,
            entry: IpEntry,
        ) -> Result<(), String> {
            self.record_set(Call::DeleteElement, set_name, &[entry]);
            Ok(())
        }
    }
}
