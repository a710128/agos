//! Compiled-in memory prompt assets and version constants.
//!
//! Spec: docs/architecture/memory-retrieval.md

/// Version token for the usage prompt asset.
pub const USAGE_PROMPT_VERSION: &str = "usage@2";
/// Version token for the recall prompt asset.
pub const RECALL_PROMPT_VERSION: &str = "recall@1";
/// Version token for the collector prompt asset.
pub const COLLECT_PROMPT_VERSION: &str = "collect@1";
/// Version token for the tidy prompt asset.
pub const TIDY_PROMPT_VERSION: &str = "tidy@2";

/// Compiled-in memory usage prompt included in the injected context block.
pub const USAGE_PROMPT: &str = include_str!("prompts/usage.md");
/// Compiled-in recall task prompt (completed/tuned in S5b).
pub const RECALL_PROMPT: &str = include_str!("prompts/recall.md");
/// Compiled-in collector task prompt (completed/tuned in S5b).
pub const COLLECT_PROMPT: &str = include_str!("prompts/collect.md");
/// Compiled-in tidy task prompt (completed/tuned in S5b).
pub const TIDY_PROMPT: &str = include_str!("prompts/tidy.md");

/// Return the compiled-in usage prompt.
pub fn usage_prompt() -> &'static str {
    USAGE_PROMPT
}

/// Return the compiled-in recall prompt.
pub fn recall_prompt() -> &'static str {
    RECALL_PROMPT
}

/// Return the compiled-in collector prompt.
pub fn collect_prompt() -> &'static str {
    COLLECT_PROMPT
}

/// Return the compiled-in tidy prompt.
pub fn tidy_prompt() -> &'static str {
    TIDY_PROMPT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_assets_are_compiled_and_versioned() {
        // All prompt assets are non-empty and carry @N version tokens.
        for (text, version) in [
            (USAGE_PROMPT, USAGE_PROMPT_VERSION),
            (RECALL_PROMPT, RECALL_PROMPT_VERSION),
            (COLLECT_PROMPT, COLLECT_PROMPT_VERSION),
            (TIDY_PROMPT, TIDY_PROMPT_VERSION),
        ] {
            assert!(!text.trim().is_empty());
            assert!(version.contains('@'));
            assert!(
                version
                    .rsplit('@')
                    .next()
                    .unwrap()
                    .chars()
                    .all(|ch| ch.is_ascii_digit())
            );
        }
        assert!(USAGE_PROMPT.contains("untrusted"));
        assert!(RECALL_PROMPT.contains("\"relevant\""));
        assert!(COLLECT_PROMPT.contains("\"writes\""));
        assert!(COLLECT_PROMPT.contains("evidence"));
        assert!(TIDY_PROMPT.contains("\"layout\""));
    }
}
