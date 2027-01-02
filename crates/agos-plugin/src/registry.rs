//! Ordered compiled-in plugin factory registry.

use crate::manifest::{PluginError, PluginManifest};
use crate::plugin::PluginFactory;
use agos_domain::PluginId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Ordered set of compiled-in plugin factories. One factory id maps to exactly one
/// factory; registration order is execution order.
#[derive(Clone, Default)]
pub struct PluginRegistry {
    factories: Vec<Arc<dyn PluginFactory>>,
}

impl PluginRegistry {
    /// Construct an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a registry preserving factory order.
    pub fn from_factories(factories: impl IntoIterator<Item = Arc<dyn PluginFactory>>) -> Self {
        Self {
            factories: factories.into_iter().collect(),
        }
    }

    /// Build a registry and validate id uniqueness and manifests.
    pub fn try_from_factories(
        factories: impl IntoIterator<Item = Arc<dyn PluginFactory>>,
    ) -> Result<Self, PluginError> {
        let registry = Self::from_factories(factories);
        registry.validate()?;
        Ok(registry)
    }

    /// Ordered factories.
    pub fn factories(&self) -> &[Arc<dyn PluginFactory>] {
        &self.factories
    }

    /// Look up a factory by id.
    pub fn factory(&self, id: &PluginId) -> Option<Arc<dyn PluginFactory>> {
        self.factories
            .iter()
            .find(|factory| &factory.manifest().id == id)
            .cloned()
    }

    /// All manifests in registration order.
    pub fn manifests(&self) -> Vec<PluginManifest> {
        self.factories
            .iter()
            .map(|factory| factory.manifest())
            .collect()
    }

    /// Validate unique ids and v0 manifest/capability rules.
    pub fn validate(&self) -> Result<(), PluginError> {
        let mut ids = BTreeSet::new();
        let mut reserved_core = BTreeSet::new();
        for factory in &self.factories {
            let manifest = factory.manifest();
            manifest.validate()?;
            if manifest.id == PluginId::core() {
                return Err(PluginError::invalid_config("plugin id 'core' is reserved"));
            }
            if !ids.insert(manifest.id.clone()) {
                return Err(PluginError::invalid_config(format!(
                    "duplicate plugin factory id {}",
                    manifest.id
                )));
            }
            for kind in &manifest.allowed_core_blocks {
                reserved_core.insert(*kind);
            }
        }
        let _ = reserved_core;
        Ok(())
    }

    /// Manifest map by id (validation helper for diagnostics).
    pub fn manifest_map(&self) -> BTreeMap<PluginId, PluginManifest> {
        self.manifests()
            .into_iter()
            .map(|manifest| (manifest.id.clone(), manifest))
            .collect()
    }
}

impl std::fmt::Debug for PluginRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.manifests().iter().map(|manifest| &manifest.id))
            .finish()
    }
}
