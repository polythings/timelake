//! Topics to read, which may name the parts that become fields.

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;

/// The topics an input reads, such as `plants/{site}/{device}/telemetry`. `{name}` is any one level,
/// and every record of a message gets its text as the field `name`. MQTT's wildcards work too: `+` is
/// any one level, and `#` at the end all levels below.
///
/// ```
/// use timelake_ingest::config::Topic;
/// let topic: Topic = "plants/{site}/+/telemetry".parse()?;
/// assert_eq!(topic.filter(), "plants/+/+/telemetry");
/// assert_eq!(topic.fields("plants/berlin/7/telemetry"), Some(vec![("site", "berlin")]));
/// assert_eq!(topic.fields("plants/berlin/7/log"), None);
/// # Ok::<(), String>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct Topic {
    text: String,
    levels: Vec<Level>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Level {
    Exactly(String),
    Any,
    Field(String),
    /// This level and all below it.
    Rest,
}

impl Topic {
    /// The topic filter to subscribe to.
    pub fn filter(&self) -> String {
        let levels = self.levels.iter().map(|level| match level {
            Level::Exactly(text) => text,
            Level::Any | Level::Field(_) => "+",
            Level::Rest => "#",
        });
        levels.collect::<Vec<_>>().join("/")
    }

    /// The names of the fields it gives.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.levels.iter().filter_map(|level| if let Level::Field(name) = level { Some(name.as_str()) } else { None })
    }

    /// The fields that `topic` gives, or `None` if it isn't one of these topics.
    pub fn fields<'t>(&'t self, topic: &'t str) -> Option<Vec<(&'t str, &'t str)>> {
        let mut fields = vec![];
        let mut texts = topic.split('/');
        for level in self.matched() {
            // `a/#` is also the topic `a`.
            if *level == Level::Rest {
                return Some(fields);
            }
            let text = texts.next()?;
            match level {
                Level::Exactly(exactly) if exactly != text => return None,
                Level::Field(name) => fields.push((name.as_str(), text)),
                _ => {}
            }
        }
        texts.next().is_none().then_some(fields)
    }

    /// The levels a message's topic has: without the `$share/<group>/` of a subscription that several
    /// clients share.
    fn matched(&self) -> &[Level] {
        match &self.levels[..] {
            [Level::Exactly(share), _, rest @ ..] if share == "$share" => rest,
            levels => levels,
        }
    }
}

impl FromStr for Topic {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = |why: &str| format!("the topic {text:?} {why}");
        let count = text.split('/').count();
        let mut levels = vec![];
        for (i, level) in text.split('/').enumerate() {
            let name = level.strip_prefix('{').and_then(|l| l.strip_suffix('}'));
            levels.push(match (level, name) {
                ("+", _) => Level::Any,
                ("#", _) if i + 1 == count => Level::Rest,
                (_, Some(name)) if !name.is_empty() && !name.contains(['{', '}', '+', '#', '\0']) => {
                    Level::Field(name.into())
                }
                _ if level.contains(['{', '}', '+', '#', '\0']) => {
                    return Err(invalid("needs {name}, + and # to be whole levels, and # to be the last one"));
                }
                _ => Level::Exactly(level.into()),
            });
        }
        let topic = Self { text: text.into(), levels };
        if text.is_empty() || topic.matched().is_empty() {
            return Err(invalid("is empty"));
        }
        let names: Vec<_> = topic.names().collect();
        match names.iter().enumerate().find(|(i, name)| names[..*i].contains(name)) {
            Some((_, twice)) => Err(invalid(&format!("has {{{twice}}} twice"))),
            None => Ok(topic),
        }
    }
}

impl TryFrom<String> for Topic {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        text.parse()
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topics_match_as_a_broker_matches_them() {
        let is = |pattern: &str, topic: &str| pattern.parse::<Topic>().unwrap().fields(topic).is_some();
        for (pattern, topic, matches) in [
            ("a/b", "a/b", true),
            ("a/b", "a/b/c", false),
            ("a/b", "a", false),
            ("a/+", "a/b", true),
            ("a/+", "a/", true),
            ("a/+", "a", false),
            ("a/+/c", "a/b/d", false),
            ("a/#", "a/b/c", true),
            ("a/#", "a", true),
            ("#", "a/b", true),
            ("/a", "/a", true),
            ("/a", "a", false),
            ("$share/one/a/{b}", "a/1", true),
            ("$share/one/a/{b}", "$share/one/a/1", false),
        ] {
            assert_eq!(is(pattern, topic), matches, "{pattern} and {topic}");
        }
    }

    #[test]
    fn a_mistake_in_a_topic_is_found() {
        for (topic, why) in [
            ("", "is empty"),
            ("$share/one", "is empty"),
            ("a/#/b", "whole levels"),
            ("a/b{c}", "whole levels"),
            ("a/{}", "whole levels"),
            ("a+", "whole levels"),
            ("{a}/{b}/{a}", "has {a} twice"),
        ] {
            let error = topic.parse::<Topic>().unwrap_err();
            assert!(error.contains(why), "{error}");
        }
    }
}
