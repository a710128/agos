//! Reserved MCP tool source and executor port boundary.
//!
//! Spec: docs/architecture/tools.md
//!
//! M2 does not implement MCP. TODO(M4): add the `agos-mcp` crate and plug its
//! executors into the [`crate::tools::ToolInvoker`] port; MCP wire types stay
//! outside `agos-tools` and never leak into the kernel object model.

/// Reserved marker for the future MCP tool source boundary.
#[derive(Debug, Clone, Copy, Default)]
pub struct McpToolSourcePort;
