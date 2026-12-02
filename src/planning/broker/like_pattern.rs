const MAX_PATTERN_BYTES: usize = 256;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum PatternError {
    TooLong,
    LeadingWildcard,
}

impl PatternError {
    pub(super) fn reason(&self) -> String {
        match self {
            Self::TooLong => format!("exceeds {MAX_PATTERN_BYTES} UTF-8 bytes"),
            Self::LeadingWildcard => {
                "starts with a wildcard without verified indexed support".into()
            }
        }
    }
}

/// PostgreSQL consumes an escaped wildcard as a literal prefix. Keep the
/// conservative policy for dialects without a verified escape contract.
pub(super) fn validate(pattern: &str, postgres_escapes: bool) -> Result<(), PatternError> {
    if pattern.len() > MAX_PATTERN_BYTES {
        return Err(PatternError::TooLong);
    }
    let mut chars = pattern.chars();
    let prefix = chars.next();
    let checked = if prefix == Some('\\') && !postgres_escapes {
        chars.next()
    } else {
        prefix
    };
    if matches!(checked, Some('%' | '_')) {
        return Err(PatternError::LeadingWildcard);
    }
    Ok(())
}

/// Find literal runs for PostgreSQL to check under its own character
/// classification and folding rules. Preserve non-ASCII scalars because Rust's
/// word classification need not match the database locale.
pub(super) fn interior_trigram_candidates(pattern: &str) -> Vec<String> {
    let mut candidates = Vec::new();
    let mut run = String::new();
    let mut chars = pattern.chars();
    let mut literal_chars = 0;
    while let Some(ch) = chars.next() {
        let literal = match ch {
            '\\' => chars.next(),
            '%' | '_' => None,
            _ => Some(ch),
        };
        if let Some(value) =
            literal.filter(|value| value.is_ascii_alphanumeric() || !value.is_ascii())
        {
            run.push(value);
            literal_chars += 1;
        } else {
            if literal_chars >= 3 {
                candidates.push(std::mem::take(&mut run));
            }
            run.clear();
            literal_chars = 0;
        }
    }
    if literal_chars >= 3 {
        candidates.push(run);
    }
    candidates
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn genuine_leading_wildcards_stay_denied() {
        for pattern in ["%name%", "_name", "%", "_\\%"] {
            assert_eq!(validate(pattern, true), Err(PatternError::LeadingWildcard));
            assert_eq!(validate(pattern, false), Err(PatternError::LeadingWildcard));
        }
    }

    #[test]
    fn escaped_wildcards_are_anchored_only_with_postgres_semantics() {
        for pattern in [r"\%name%", r"\_name", r"\_"] {
            assert_eq!(validate(pattern, true), Ok(()));
            assert_eq!(validate(pattern, false), Err(PatternError::LeadingWildcard));
        }
        for pattern in [r"\\%ending", r"abc\_%", "normal%", ""] {
            assert_eq!(validate(pattern, true), Ok(()));
            assert_eq!(validate(pattern, false), Ok(()));
        }
    }

    #[test]
    fn length_budget_counts_utf8_bytes() {
        assert_eq!(validate(&"é".repeat(128), true), Ok(()));
        assert_eq!(validate(&"é".repeat(129), true), Err(PatternError::TooLong));
    }

    #[test]
    fn trigram_interiors_follow_literal_runs_across_wildcard_and_escaped_boundaries() {
        for pattern in ["%a%b%c%", "%AB%", r"%AB\_C%", r"%AB\%C%", r"%AB\\C%"] {
            assert!(interior_trigram_candidates(pattern).is_empty(), "{pattern}");
        }
        assert_eq!(
            interior_trigram_candidates(r"%Al\i_Ali\%Rahman%"),
            ["Ali", "Ali", "Rahman"]
        );
        assert_eq!(
            interior_trigram_candidates("%বাংলা%東京駅%"),
            ["বাংলা", "東京駅"]
        );
    }
}
