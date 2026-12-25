use axum::http::{HeaderMap, HeaderValue, header};
use subtle::ConstantTimeEq;

/// Whether a request's `Authorization` header is one of `schemes` (such as `Bearer`) with `token`. The comparison takes
/// the same time wherever the two differ, so the time of an answer doesn't tell how much of a guess was right.
pub fn has_token(headers: &HeaderMap, schemes: &[&str], token: &str) -> bool {
    let given = headers.get(header::AUTHORIZATION).map_or(&b""[..], HeaderValue::as_bytes);
    let Some(space) = given.iter().position(|&b| b == b' ') else { return false };
    let (scheme, given) = (&given[..space], &given[space + 1..]);
    schemes.iter().any(|known| scheme.eq_ignore_ascii_case(known.as_bytes())) && given.ct_eq(token.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_whole_token_in_a_known_scheme_counts() {
        let sent =
            |value: &'static str| HeaderMap::from_iter([(header::AUTHORIZATION, HeaderValue::from_static(value))]);
        for right in ["Bearer secret", "bearer secret", "Token secret"] {
            assert!(has_token(&sent(right), &["Bearer", "Token"], "secret"), "{right}");
        }
        for wrong in [
            "",
            "secret",
            " secret",
            "Bearer",
            "Bearer ",
            "Bearer secre",
            "Bearer secrets",
            "Bearer  secret",
            "Basic secret",
        ] {
            assert!(!has_token(&sent(wrong), &["Bearer", "Token"], "secret"), "{wrong:?}");
        }
        assert!(!has_token(&HeaderMap::new(), &["Bearer"], "secret"));
    }
}
