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

/// Grade only the final assistant output text.
pub fn grade_output(
    output: &str,
    grading: &Grading,
    empty_policy: EmptyGradingPolicy,
) -> GradeOutcome {
    let missing_include: Vec<String> = grading
        .must_include
        .iter()
        .filter(|needle| !output.contains(needle.as_str()))
        .cloned()
        .collect();
    let hit_exclude: Vec<String> = grading
        .must_exclude
        .iter()
        .filter(|needle| output.contains(needle.as_str()))
        .cloned()
        .collect();
    if grading.must_include.is_empty() && grading.must_exclude.is_empty() {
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
