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

    /// Build and validate a registry preserving factory order.
    ///
    /// Unvalidated registries are not constructible through the public API.
    pub fn try_from_factories(
        factories: impl IntoIterator<Item = Arc<dyn PluginFactory>>,
    ) -> Result<Self, PluginError> {
        let registry = Self {
            factories: factories.into_iter().collect(),
        };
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
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BotPlugin, Capability, PluginError, PluginFactory, PluginManifest, PluginOpenCtx,
        PluginOpenError, PluginVersion,
    };
    use agos_domain::PluginId;

    struct TestFactory(PluginManifest);

    impl TestFactory {
        fn new(id: &str, capabilities: BTreeSet<Capability>) -> Arc<Self> {
            Arc::new(Self(PluginManifest::new(
                PluginId::new(id).unwrap(),
                PluginVersion::new(1, 0, 0),
                capabilities,
                BTreeSet::new(),
            )))
        }
    }

    impl PluginFactory for TestFactory {
        fn manifest(&self) -> PluginManifest {
            self.0.clone()
        }
        fn validate_config(&self, config: &agos_domain::JsonValue) -> Result<(), PluginError> {
            agos_domain::validate_plugin_config(config).map_err(PluginError::invalid_config)
        }
        fn open(&self, _ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError> {
            Err(PluginOpenError::Fatal(PluginError::invalid_config(
                "test factory is registry-only",
            )))
        }
    }

    #[test]
    fn registry_rejects_duplicate_ids_core_and_compaction_capability() {
        let a: Arc<dyn PluginFactory> = TestFactory::new("alpha", BTreeSet::new());
        let b: Arc<dyn PluginFactory> = TestFactory::new("alpha", BTreeSet::new());
        assert!(PluginRegistry::try_from_factories([a, b]).is_err());
        assert!(PluginId::new("core").is_err());
        let compact: Arc<dyn PluginFactory> =
            TestFactory::new("compact", BTreeSet::from([Capability::Compaction]));
        assert!(PluginRegistry::try_from_factories([compact]).is_err());
        let ok: Arc<dyn PluginFactory> =
            TestFactory::new("ok", BTreeSet::from([Capability::ThreadHooks]));
        assert_eq!(
            PluginRegistry::try_from_factories([ok])
                .unwrap()
                .manifests()
                .len(),
            1
        );
    }
}
