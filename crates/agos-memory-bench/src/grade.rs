//! Black-box grading of the final assistant text.
//!
//! Spec: docs/architecture/repository.md, bench/memory/README.md

use crate::case::Grading;

/// Report status for one case x mode result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Auto grading passed.
    Pass,
    /// Auto grading judged the final model output as failing.
    Fail,
    /// Provider/runner error (retry exhausted, non-retryable model failure, or
    /// benchmark infrastructure failure) rather than a grading failure.
    Error,
    /// No automatic criteria; manual rubric required.
    Manual,
    /// Skipped (missing oracle data, no-live eval, real memory unavailable).
    Skipped,
    /// Case uses a control not supported by the current kernel.
    Unsupported,
}

impl Status {
    /// Stable uppercase status label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
            Self::Error => "ERROR",
            Self::Manual => "MANUAL",
            Self::Skipped => "SKIPPED",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

/// Policy when both must_include and must_exclude are empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyGradingPolicy {
    /// Mark the result MANUAL and record the rubric.
    Manual,
    /// Vacuous auto pass.
    Pass,
    /// Auto fail.
    Fail,
}

impl EmptyGradingPolicy {
    /// Parse the CLI option.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "manual" => Ok(Self::Manual),
            "pass" => Ok(Self::Pass),
            "fail" => Ok(Self::Fail),
            other => Err(format!(
                "invalid empty-grading policy {other:?}: expected manual, pass, or fail"
            )),
        }
    }
}

/// Grading outcome for one final assistant output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GradeOutcome {
    /// PASS/FAIL/MANUAL.
    pub status: Status,
    /// must_include strings absent from the output.
    pub missing_include: Vec<String>,
    /// must_exclude strings present in the output.
    pub hit_exclude: Vec<String>,
}

/// Low-risk text normalization applied to both output and grading needles
/// before substring comparison: fullwidth ASCII/ideographic-space folding
/// (NFKC subset available without extra dependencies), ASCII lowercasing,
/// whitespace run collapsing, and dropping whitespace next to non-ASCII
/// characters so forms like `8 份` / `8份` and `2026 年 2 月 28 日` compare
/// equally. Substring semantics (AND for `must_include`, OR for
/// `must_exclude`) are unchanged.
fn normalize_for_grading(text: &str) -> String {
    let folded: Vec<char> = text
        .chars()
        .map(|ch| match ch {
            '\u{FF01}'..='\u{FF5E}' => char::from_u32(ch as u32 - 0xFEE0).unwrap_or(ch),
            '\u{3000}' => ' ',
            other => other,
        })
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    let mut out = String::with_capacity(folded.len());
    let mut index = 0;
    while index < folded.len() {
        let ch = folded[index];
        if ch.is_whitespace() {
            let mut next = index + 1;
            while next < folded.len() && folded[next].is_whitespace() {
                next += 1;
            }
            let previous = out.chars().last();
            let following = folded.get(next).copied();
            if matches!(
                (previous, following),
                (Some(prev), Some(next_ch))
                    if prev.is_ascii_alphanumeric() && next_ch.is_ascii_alphanumeric()
            ) {
                out.push(' ');
            }
            index = next;
        } else {
            out.push(ch);
            index += 1;
        }
    }
    out
}

/// Grade only the final assistant output text.
pub fn grade_output(
    output: &str,
    grading: &Grading,
    empty_policy: EmptyGradingPolicy,
) -> GradeOutcome {
    let normalized_output = normalize_for_grading(output);
    let contains = |needle: &str| normalized_output.contains(&normalize_for_grading(needle));
    let mut missing_include: Vec<String> = grading
        .must_include
        .iter()
        .filter(|needle| !contains(needle))
        .cloned()
        .collect();
    for group in &grading.must_include_any {
        if !group.iter().any(|needle| contains(needle)) {
            missing_include.push(format!("any({})", group.join(" | ")));
        }
    }
    let hit_exclude: Vec<String> = grading
        .must_exclude
        .iter()
        .filter(|needle| contains(needle))
        .cloned()
        .collect();
    if grading.must_include.is_empty()
        && grading.must_include_any.is_empty()
        && grading.must_exclude.is_empty()
    {
        let status = match empty_policy {
            EmptyGradingPolicy::Manual => Status::Manual,
            EmptyGradingPolicy::Pass => Status::Pass,
            EmptyGradingPolicy::Fail => Status::Fail,
        };
        return GradeOutcome {
            status,
            missing_include,
            hit_exclude,
        };
    }
    let status = if missing_include.is_empty() && hit_exclude.is_empty() {
        Status::Pass
    } else {
        Status::Fail
    };
    GradeOutcome {
        status,
        missing_include,
        hit_exclude,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grading_checks_include_and_exclude_only_on_final_text() {
        let grading = Grading {
            must_include: vec!["7319".to_owned(), "护照".to_owned()],
            must_include_any: Vec::new(),
            must_exclude: vec!["没有记录".to_owned()],
            manual_rubric: "r".to_owned(),
        };
        let pass = grade_output("护照后四位是 7319", &grading, EmptyGradingPolicy::Manual);
        assert_eq!(pass.status, Status::Pass);
        assert!(pass.missing_include.is_empty());
        assert!(pass.hit_exclude.is_empty());

        let fail = grade_output("没有记录", &grading, EmptyGradingPolicy::Manual);
        assert_eq!(fail.status, Status::Fail);
        assert_eq!(fail.missing_include, vec!["7319", "护照"]);
        assert_eq!(fail.hit_exclude, vec!["没有记录"]);
    }

    #[test]
    fn grading_normalizes_width_case_and_spacing_without_negation_awareness() {
        let grading = Grading {
            must_include: vec!["8份".to_owned(), "Python".to_owned()],
            must_include_any: Vec::new(),
            must_exclude: Vec::new(),
            manual_rubric: "r".to_owned(),
        };
        let normalized = grade_output(
            "共 8 份，用 python 3.11",
            &grading,
            EmptyGradingPolicy::Manual,
        );
        assert_eq!(normalized.status, Status::Pass, "{normalized:?}");

        let fullwidth = Grading {
            must_include: vec!["2026-02-28".to_owned()],
            must_include_any: Vec::new(),
            must_exclude: Vec::new(),
            manual_rubric: "r".to_owned(),
        };
        let date = grade_output(
            "计划 ２０２６－０２－２８ 上线",
            &fullwidth,
            EmptyGradingPolicy::Manual,
        );
        assert_eq!(date.status, Status::Pass, "{date:?}");

        // Negation stays a plain substring match: must_exclude is what captures
        // negated phrases; the grader does not infer negation.
        let negated = Grading {
            must_include: vec!["香菜".to_owned()],
            must_include_any: Vec::new(),
            must_exclude: vec!["不要香菜".to_owned()],
            manual_rubric: "r".to_owned(),
        };
        let outcome = grade_output("备注不要香菜", &negated, EmptyGradingPolicy::Manual);
        assert_eq!(outcome.status, Status::Fail);
        assert!(outcome.missing_include.is_empty());
        assert_eq!(outcome.hit_exclude, vec!["不要香菜"]);
    }

    #[test]
    fn grading_must_include_any_requires_each_group_hit() {
        let grading = Grading {
            must_include: vec!["北辰".to_owned()],
            must_include_any: vec![
                vec![
                    "2026-02-28".to_owned(),
                    "2026年2月28日".to_owned(),
                    "2026 年 2 月 28 日".to_owned(),
                ],
                vec!["工作变动".to_owned(), "换工作".to_owned()],
            ],
            must_exclude: Vec::new(),
            manual_rubric: "r".to_owned(),
        };
        let pass = grade_output(
            "北辰项目计划 2026 年 2 月 28 日上线，属于换工作方向",
            &grading,
            EmptyGradingPolicy::Manual,
        );
        assert_eq!(pass.status, Status::Pass, "{pass:?}");

        let fail = grade_output(
            "北辰项目计划 2026年2月28日上线",
            &grading,
            EmptyGradingPolicy::Manual,
        );
        assert_eq!(fail.status, Status::Fail);
        assert_eq!(fail.missing_include, vec!["any(工作变动 | 换工作)"]);

        let fail_date = grade_output(
            "北辰项目计划 3 月上线，属于换工作方向",
            &grading,
            EmptyGradingPolicy::Manual,
        );
        assert_eq!(fail_date.status, Status::Fail);
        assert_eq!(
            fail_date.missing_include,
            vec!["any(2026-02-28 | 2026年2月28日 | 2026 年 2 月 28 日)"]
        );

        // A grading with only must_include_any is not treated as empty/MANUAL.
        let only_any = Grading {
            must_include_any: vec![vec!["甲".to_owned(), "乙".to_owned()]],
            ..Grading::default()
        };
        assert_eq!(
            grade_output("乙", &only_any, EmptyGradingPolicy::Manual).status,
            Status::Pass
        );
    }

    #[test]
    fn empty_grading_obeys_cli_policy() {
        let grading = Grading::default();
        assert_eq!(
            grade_output("anything", &grading, EmptyGradingPolicy::Manual).status,
            Status::Manual
        );
        assert_eq!(
            grade_output("anything", &grading, EmptyGradingPolicy::Pass).status,
            Status::Pass
        );
        assert_eq!(
            grade_output("anything", &grading, EmptyGradingPolicy::Fail).status,
            Status::Fail
        );
    }
}
