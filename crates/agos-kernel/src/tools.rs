//! Composite tool source enforcing one `tool_name -> owner` mapping.
//!
//! Spec: docs/architecture/kernel.md (INV-KER-4)

use agos_thread::{
    TaskContext, ToolCallRequest, ToolError, ToolExecution, ToolName, ToolSource, ToolSpec,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(crate) struct CompositeToolSource {
    sources: Vec<Arc<dyn ToolSource>>,
    diagnostics: Arc<Mutex<Vec<String>>>,
}

impl CompositeToolSource {
    pub(crate) fn new(
        sources: Vec<Arc<dyn ToolSource>>,
        diagnostics: Arc<Mutex<Vec<String>>>,
    ) -> Self {
        Self {
            sources,
            diagnostics,
        }
    }

    fn record_diagnostic(&self, message: String) {
        let mut diagnostics = self
            .diagnostics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !diagnostics.iter().any(|existing| existing == &message) {
            diagnostics.push(message);
        }
    }

    fn resolve(&self, ctx: &TaskContext) -> BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> {
        let mut owners: BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> = BTreeMap::new();
        for (index, source) in self.sources.iter().enumerate() {
            for spec in source.specs(ctx) {
                if !ctx.tool_policy.allows(&spec.name) {
                    continue;
                }
                if owners.contains_key(&spec.name) {
                    self.record_diagnostic(format!(
                        "duplicate tool name {:?} from source {} ignored; first owner kept",
                        spec.name.as_str(),
                        index
                    ));
                    continue;
                }
                owners.insert(spec.name.clone(), (Arc::clone(source), spec));
            }
        }
        owners
    }
}

impl ToolSource for CompositeToolSource {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.resolve(ctx)
            .into_values()
            .map(|(_, spec)| spec)
            .collect()
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if !ctx.tool_policy.allows(&call.tool_name) {
            return Err(
                ToolError::new(format!("tool {} is not allowed", call.tool_name))
                    .with_code("tool_not_allowed"),
            );
        }
        let owners = self.resolve(ctx);
        match owners.get(&call.tool_name) {
            Some((source, _)) => source.start(call, ctx),
            None => Err(ToolError::new(format!("unknown tool {}", call.tool_name))
                .with_code("unknown_tool")),
        }
    }
}
