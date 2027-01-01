//! Minimal tool registry shell with single-owner mapping and policy filtering.
//!
//! Spec: docs/architecture/tools.md

use agos_thread::{
    TaskContext, ToolCallRequest, ToolError, ToolExecution, ToolName, ToolPolicy, ToolSource,
    ToolSpec,
};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Synchronous tool handler registered in a [`ToolRuntime`].
pub type ToolHandler =
    Arc<dyn Fn(&ToolCallRequest, &TaskContext) -> Result<ToolExecution, ToolError> + Send + Sync>;

struct ToolEntry {
    spec: ToolSpec,
    handler: ToolHandler,
}

impl fmt::Debug for ToolEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolEntry")
            .field("spec", &self.spec)
            .finish()
    }
}

/// Tool registry whose single owner map drives specs and dispatch from the same source.
#[derive(Debug, Default)]
pub struct ToolRuntime {
    entries: BTreeMap<ToolName, ToolEntry>,
    order: Vec<ToolName>,
    diagnostics: Vec<String>,
}

impl ToolRuntime {
    /// Construct an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one tool; duplicate names keep the first owner and record a diagnostic.
    ///
    /// Returns `true` when this registration became the owner, `false` when it was
    /// ignored as a duplicate.
    pub fn register(&mut self, spec: ToolSpec, handler: ToolHandler) -> bool {
        if self.entries.contains_key(&spec.name) {
            self.diagnostics.push(format!(
                "duplicate tool name {:?} ignored; first owner kept",
                spec.name.as_str()
            ));
            return false;
        }
        self.order.push(spec.name.clone());
        self.entries
            .insert(spec.name.clone(), ToolEntry { spec, handler });
        true
    }

    /// Registration diagnostics such as duplicate owner conflicts.
    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }

    /// Number of owned tools.
    pub fn tool_count(&self) -> usize {
        self.entries.len()
    }

    /// Whether a tool name has an owner.
    pub fn contains(&self, name: &ToolName) -> bool {
        self.entries.contains_key(name)
    }

    /// Registered specs in registration order, filtered by `ctx.tool_policy`.
    pub fn filtered_specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.order
            .iter()
            .filter_map(|name| self.entries.get(name))
            .filter(|entry| ctx.tool_policy.allows(&entry.spec.name))
            .map(|entry| entry.spec.clone())
            .collect()
    }

    fn allowed_entry(&self, name: &ToolName, policy: &ToolPolicy) -> Option<&ToolEntry> {
        if !policy.allows(name) {
            return None;
        }
        self.entries.get(name)
    }
}

impl ToolSource for ToolRuntime {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.filtered_specs(ctx)
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if !ctx.tool_policy.allows(&call.tool_name) {
            return Err(
                ToolError::new(format!("tool {} is not allowed", call.tool_name))
                    .with_code("tool_not_allowed"),
            );
        }
        let Some(entry) = self.allowed_entry(&call.tool_name, &ctx.tool_policy) else {
            return Err(ToolError::new(format!("unknown tool {}", call.tool_name))
                .with_code("unknown_tool"));
        };
        (entry.handler)(&call, ctx)
    }
}
