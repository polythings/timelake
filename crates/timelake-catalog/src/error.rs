use thiserror::Error as ThisError;

/// `Result` with the catalog's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why the catalog didn't do what it was asked, by the answer that the Iceberg REST API has for it
/// ([`Error::status`] and [`Error::kind`]). The texts are for clients: they have no answer of the
/// storage service in them, which can repeat what it was sent.
#[derive(Clone, Debug, ThisError)]
#[non_exhaustive]
pub enum Error {
    /// The request can't be read, or asks for something that can't be here.
    #[error("{0}")]
    BadRequest(String),
    /// The namespace doesn't exist.
    #[error("Namespace does not exist: {0}")]
    NoSuchNamespace(String),
    /// The table doesn't exist.
    #[error("Table does not exist: {0}")]
    NoSuchTable(String),
    /// There is a namespace or a table with that name.
    #[error("{0}")]
    AlreadyExists(String),
    /// The namespace has tables, so it can't be dropped.
    #[error("Namespace is not empty: {0}")]
    NamespaceNotEmpty(String),
    /// The table isn't as the client's requirements say, or another writer committed first. The change isn't in the table.
    #[error("{0}")]
    CommitFailed(String),
    /// Nobody can tell whether the commit went through: it may be in the table. Its files must stay.
    #[error("Commit outcome unknown: {0}")]
    CommitStateUnknown(String),
    /// The API has it, and this catalog doesn't.
    #[error("{0}")]
    Unsupported(String),
    /// Object storage failed: nothing was committed. A drop can be cut short by it, and repeating it does the rest.
    #[error("{0}")]
    Unavailable(String),
    /// The catalog can't read what is in the bucket.
    #[error("{0}")]
    Internal(String),
}

impl Error {
    /// The HTTP status that the REST API answers with.
    pub fn status(&self) -> u16 {
        match self {
            Self::BadRequest(_) => 400,
            Self::NoSuchNamespace(_) | Self::NoSuchTable(_) => 404,
            Self::Unsupported(_) => 406,
            Self::AlreadyExists(_) | Self::NamespaceNotEmpty(_) | Self::CommitFailed(_) => 409,
            Self::CommitStateUnknown(_) | Self::Internal(_) => 500,
            Self::Unavailable(_) => 503,
        }
    }

    /// The REST API's name for the error (`type` in its error model).
    pub fn kind(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "BadRequestException",
            Self::NoSuchNamespace(_) => "NoSuchNamespaceException",
            Self::NoSuchTable(_) => "NoSuchTableException",
            Self::AlreadyExists(_) => "AlreadyExistsException",
            Self::NamespaceNotEmpty(_) => "NamespaceNotEmptyException",
            Self::CommitFailed(_) => "CommitFailedException",
            Self::CommitStateUnknown(_) => "CommitStateUnknownException",
            Self::Unsupported(_) => "UnsupportedOperationException",
            Self::Internal(_) => "InternalServerError",
            Self::Unavailable(_) => "ServiceUnavailableException",
        }
    }
}

impl Error {
    /// The engine's errors, as a commit meets them, or a create.
    pub(crate) fn of_commit(e: timelake::Error) -> Self {
        use timelake::Error as E;
        match e {
            E::CommitUnknown(what) => Self::CommitStateUnknown(without_answer(&what)),
            E::Conflict(what) => Self::CommitFailed(what),
            E::AlreadyExists(what) => Self::AlreadyExists(format!("Table already exists: {what}")),
            // What the client asks for, and not what is in the bucket, which was read before.
            E::Invalid(why) => Self::BadRequest(why),
            e @ (E::Format(_) | E::Iceberg(_) | E::Arrow(_)) => Self::BadRequest(without_answer(&e.to_string())),
            e => e.into(),
        }
    }
}

/// The engine's errors, as loading a table meets them.
impl From<timelake::Error> for Error {
    fn from(e: timelake::Error) -> Self {
        use timelake::Error as E;
        match e {
            E::NotFound(what) => Self::NoSuchTable(what),
            E::ObjectStore(_) | E::Io(_) => Self::Unavailable(without_answer(&e.to_string())),
            // Not the client's doing: what is in the bucket can't be read.
            e => Self::Internal(without_answer(&e.to_string())),
        }
    }
}

/// An error's text without the storage service's answer, if it ends with one. Object stores answer
/// a refused request with what they were sent, such as the access key's id and the signature, which
/// neither clients nor logs should get. Of the answer (XML or JSON) only its error code is kept.
fn without_answer(text: &str) -> String {
    let Some(start) = text.find(['<', '{']) else { return text.to_string() };
    let (said, answer) = text.split_at(start);
    let code = answer.split_once("<Code>").and_then(|(_, rest)| rest.split_once("</Code>")).map(|(code, _)| code);
    format!("{said}{}", code.unwrap_or("(answer left out)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// S3 repeats the access key's id and the signature that it was sent.
    #[test]
    fn storage_answers_are_not_passed_on() {
        let answer = "GET http://s3/wh?list-type=2: 403 Forbidden: <?xml version=\"1.0\"?><Error><Code>InvalidAccessKeyId\
                      </Code><AWSAccessKeyId>AKIDEXAMPLE</AWSAccessKeyId></Error>";
        let refused = Error::from(timelake::Error::Io(std::io::Error::other(answer)));
        assert_eq!((refused.status(), refused.kind()), (503, "ServiceUnavailableException"));
        let text = refused.to_string();
        assert!(text.ends_with("GET http://s3/wh?list-type=2: 403 Forbidden: InvalidAccessKeyId"), "{text}");
        assert_eq!(without_answer(r#"401: {"error": "token abc"}"#), "401: (answer left out)");
        assert_eq!(without_answer("connection refused"), "connection refused");
    }
}
