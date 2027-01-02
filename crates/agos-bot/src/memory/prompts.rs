//! Compiled-in memory prompt assets and version constants.
//!
//! Spec: docs/architecture/memory-retrieval.md

/// Version token for the usage prompt asset.
pub const USAGE_PROMPT_VERSION: &str = "usage@8";
/// Version token for the recall prompt asset.
pub const RECALL_PROMPT_VERSION: &str = "recall@2";
/// Version token for the collector prompt asset.
pub const COLLECT_PROMPT_VERSION: &str = "collect@4";
/// Version token for the tidy prompt asset.
pub const TIDY_PROMPT_VERSION: &str = "tidy@3";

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
        assert!(USAGE_PROMPT.contains("One-off requests"));
        assert!(USAGE_PROMPT.contains("Never fabricate"));
        assert!(USAGE_PROMPT.contains("Privacy:"));
        assert!(USAGE_PROMPT.contains("confirmation"));
        assert!(USAGE_PROMPT.contains("vague authorization"));
        assert!(USAGE_PROMPT.contains("neutral option"));
        assert!(USAGE_PROMPT.contains("Task-local plans or choices"));
        assert!(USAGE_PROMPT.contains("not standing agreements"));
        assert!(USAGE_PROMPT.contains("unrelated old events"));
        assert!(USAGE_PROMPT.contains("answer directly without memory tools"));
        let chars = USAGE_PROMPT.chars().count();
        assert!(
            (1000..=1300).contains(&chars),
            "usage prompt length {chars} must stay within 1000..=1300 chars"
        );
        assert!(RECALL_PROMPT.contains("\"relevant\""));
        assert!(RECALL_PROMPT.contains("One-off requests"));
        assert!(RECALL_PROMPT.contains("Privacy:"));
        assert!(RECALL_PROMPT.contains("actually exists and is active"));
        assert!(COLLECT_PROMPT.contains("\"writes\""));
        assert!(COLLECT_PROMPT.contains("evidence"));
        assert!(COLLECT_PROMPT.contains("self-contained"));
        assert!(COLLECT_PROMPT.contains("one-off request"));
        assert!(COLLECT_PROMPT.contains("in-progress task work"));
        assert!(COLLECT_PROMPT.contains("task-local context"));
        assert!(COLLECT_PROMPT.contains("task-local plan or chosen option"));
        assert!(COLLECT_PROMPT.contains("task-local plans or execution choices"));
        assert!(COLLECT_PROMPT.contains("Do not over-exclude"));
        assert!(COLLECT_PROMPT.contains("appointment date"));
        assert!(COLLECT_PROMPT.contains("even in a one-off request"));
        assert!(COLLECT_PROMPT.contains("Resolve relative dates"));
        assert!(COLLECT_PROMPT.contains("header names"));
        assert!(COLLECT_PROMPT.contains("verbatim"));
        assert!(COLLECT_PROMPT.contains("concrete verified steps"));
        let collect_chars = COLLECT_PROMPT.chars().count();
        assert!(
            collect_chars <= 8000,
            "collect prompt length {collect_chars} must stay bounded"
        );
        assert!(TIDY_PROMPT.contains("\"layout\""));
    }
}
