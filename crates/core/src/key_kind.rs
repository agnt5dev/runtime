//! The key kind an agent declares with `per`, and which kinds this runtime
//! serves.
//!
//! The instance key itself is opaque everywhere else: identity, placement,
//! the journal and the fold never ask what it names. Only the few rules that
//! differ by kind read it, and they all read it from here, so the gateway,
//! the processor and the service can't disagree on what a `per` means or on
//! whether its kind is served.

use std::fmt;

/// What an agent's instance key names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeyKind {
    /// A user of the customer's app.
    User,
    /// A group, such as a team or a channel.
    Group,
    /// A thing the agent works on, such as a repository or an account.
    Resource,
    /// Another agent.
    Agent,
    /// One piece of work that ends.
    Task,
}

/// A `per` value that names no key kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownKeyKind(pub String);

impl fmt::Display for UnknownKeyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown key kind {:?}", self.0)
    }
}

impl std::error::Error for UnknownKeyKind {}

impl KeyKind {
    pub const ALL: [KeyKind; 5] = [
        KeyKind::User,
        KeyKind::Group,
        KeyKind::Resource,
        KeyKind::Agent,
        KeyKind::Task,
    ];

    /// The kind a component's registered `per` names. `None` for no `per`;
    /// `Err` for a value no kind names. Surrounding whitespace is ignored and
    /// a blank value is no `per`, as the gateway has always read it.
    pub fn from_per(per: Option<&str>) -> Result<Option<KeyKind>, UnknownKeyKind> {
        let per = per.map(str::trim).unwrap_or_default();
        if per.is_empty() {
            return Ok(None);
        }
        KeyKind::ALL
            .into_iter()
            .find(|kind| kind.as_str() == per)
            .map(Some)
            .ok_or_else(|| UnknownKeyKind(per.to_string()))
    }

    /// Whether this runtime keeps instances for an agent of this kind.
    /// Kinds are released one at a time and never withdrawn: `group`,
    /// `agent` and `task` are registered but not served yet.
    pub const fn is_served(self) -> bool {
        matches!(self, KeyKind::User | KeyKind::Resource)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            KeyKind::User => "user",
            KeyKind::Group => "group",
            KeyKind::Resource => "resource",
            KeyKind::Agent => "agent",
            KeyKind::Task => "task",
        }
    }
}

impl fmt::Display for KeyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_names_one_of_five_kinds() {
        assert_eq!(KeyKind::from_per(None), Ok(None));
        assert_eq!(KeyKind::from_per(Some("")), Ok(None));
        assert_eq!(KeyKind::from_per(Some("  ")), Ok(None));
        assert_eq!(KeyKind::from_per(Some(" user ")), Ok(Some(KeyKind::User)));
        for kind in KeyKind::ALL {
            assert_eq!(KeyKind::from_per(Some(kind.as_str())), Ok(Some(kind)));
            assert_eq!(kind.to_string(), kind.as_str());
        }
        let names: Vec<_> = KeyKind::ALL.iter().map(|kind| kind.as_str()).collect();
        assert_eq!(names, ["user", "group", "resource", "agent", "task"]);
    }

    #[test]
    fn a_per_no_kind_names_is_an_error() {
        for per in ["team", "session", "User", "resource:repo"] {
            assert_eq!(
                KeyKind::from_per(Some(per)),
                Err(UnknownKeyKind(per.to_string())),
                "{per}"
            );
        }
    }

    #[test]
    fn user_and_resource_alone_are_served() {
        for kind in KeyKind::ALL {
            let expected = matches!(kind, KeyKind::User | KeyKind::Resource);
            assert_eq!(kind.is_served(), expected, "{kind}");
        }
    }
}
