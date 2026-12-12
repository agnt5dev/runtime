//! Who may answer an agent instance's approval request, in one place.
//!
//! Every answer path, Studio's, the CLI's, the MCP server's and the
//! customer's backend's, turns its caller into an [`Approver`] and asks
//! [`may_answer`]. The checks against a run's principals and a request's
//! `answerable_by` will be added here, so no call site changes when they are.
//!
//! For now a member answers with an approver role, and the customer's
//! backend answers with an API key that holds the `approvals` scope, on any
//! instance kind. Whoever the backend names, a principal or a mapped channel
//! identity, is recorded, not checked.

/// The API key scope that lets the customer's backend answer an agent
/// instance's approval requests. `admin` doesn't imply it: only a key that
/// holds it answers.
pub const APPROVALS_SCOPE: &str = "approvals";

/// The project roles that may answer: owner, admin and developer. A viewer
/// may not.
pub const APPROVER_ROLES: &[&str] = &["owner", "admin", "developer"];

/// The channel a member answered through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberChannel {
    Web,
    Cli,
    Mcp,
}

impl MemberChannel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Web => "web",
            Self::Cli => "cli",
            Self::Mcp => "mcp",
        }
    }
}

/// Who the backend says it answers for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Named {
    /// One of the run's principals, by the customer's user id.
    Principal(String),
    /// A person on a channel, such as a Slack user, and the customer's user
    /// id a verified mapping gives for them.
    Channel {
        provider: String,
        external_id: String,
        user_id: String,
    },
}

/// The caller of an answer, as the gateway proved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Approver {
    /// A member signed in with their own account to Studio, the CLI or the
    /// MCP server.
    Member {
        user_id: String,
        role: String,
        channel: MemberChannel,
    },
    /// The customer's backend, or a channel adapter, with an API key.
    Backend {
        api_key_id: String,
        scopes: Vec<String>,
        named: Option<Named>,
    },
}

/// Why an answer was refused. The request keeps waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// A member whose role isn't an approver role, such as a viewer.
    NotAnApproverRole,
    /// An API key without the `approvals` scope.
    MissingApprovalsScope,
    /// A caller with no user or key to record.
    Anonymous,
}

impl Refusal {
    pub const fn message(self) -> &'static str {
        match self {
            Self::NotAnApproverRole => {
                "only a signed-in owner, admin or developer of the project can answer a tool approval"
            }
            Self::MissingApprovalsScope => {
                "only an API key with the `approvals` scope can answer an agent instance's approval"
            }
            Self::Anonymous => "the answer names no one who could be recorded as answering it",
        }
    }
}

/// Whether `who` may answer a tool call's approval request.
pub fn may_answer(who: &Approver) -> Result<(), Refusal> {
    match who {
        Approver::Member { user_id, role, .. } => {
            if user_id.is_empty() {
                return Err(Refusal::Anonymous);
            }
            if APPROVER_ROLES
                .iter()
                .any(|approver| role.eq_ignore_ascii_case(approver))
            {
                Ok(())
            } else {
                Err(Refusal::NotAnApproverRole)
            }
        }
        Approver::Backend {
            api_key_id, scopes, ..
        } => {
            if api_key_id.is_empty() {
                return Err(Refusal::Anonymous);
            }
            if scopes.iter().any(|scope| scope == APPROVALS_SCOPE) {
                Ok(())
            } else {
                Err(Refusal::MissingApprovalsScope)
            }
        }
    }
}

/// What an answer records about who gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recorded {
    /// The member's user id; for the backend, the principal it named, the
    /// mapped user, or the API key's id when it named no one.
    pub decided_by: String,
    /// `web`, `cli` or `mcp` for a member, the provider for a channel
    /// identity, and `api` for the backend otherwise.
    pub channel: String,
    /// Who acted: whoever `decided_by` names, and the API key when the
    /// backend answered.
    pub actors: Vec<String>,
}

/// The channel recorded for an answer from the backend that names no
/// channel identity.
pub const API_CHANNEL: &str = "api";

pub fn recorded(who: &Approver) -> Recorded {
    match who {
        Approver::Member {
            user_id, channel, ..
        } => Recorded {
            decided_by: user_id.clone(),
            channel: channel.as_str().to_string(),
            actors: vec![user_id.clone()],
        },
        Approver::Backend {
            api_key_id, named, ..
        } => {
            let (decided_by, channel) = match named {
                Some(Named::Principal(principal)) => (principal.clone(), API_CHANNEL.to_string()),
                Some(Named::Channel {
                    provider, user_id, ..
                }) => (user_id.clone(), provider.clone()),
                None => (api_key_id.clone(), API_CHANNEL.to_string()),
            };
            let mut actors = vec![decided_by.clone()];
            if decided_by != *api_key_id {
                actors.push(api_key_id.clone());
            }
            Recorded {
                decided_by,
                channel,
                actors,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(role: &str) -> Approver {
        Approver::Member {
            user_id: "user-1".into(),
            role: role.into(),
            channel: MemberChannel::Web,
        }
    }

    fn key(scopes: &[&str], named: Option<Named>) -> Approver {
        Approver::Backend {
            api_key_id: "key-1".into(),
            scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
            named,
        }
    }

    // PERM-77, PERM-80: a member with an approver role answers, and a viewer
    // doesn't.
    #[test]
    fn a_member_answers_with_an_approver_role() {
        for role in ["owner", "admin", "developer", "Developer"] {
            assert_eq!(may_answer(&member(role)), Ok(()), "{role}");
        }
        assert_eq!(
            may_answer(&member("viewer")),
            Err(Refusal::NotAnApproverRole)
        );
        let anonymous = Approver::Member {
            user_id: String::new(),
            role: "admin".into(),
            channel: MemberChannel::Cli,
        };
        assert_eq!(may_answer(&anonymous), Err(Refusal::Anonymous));
    }

    // PERM-79, PERM-117: only a key that holds `approvals` answers, and
    // `admin` doesn't imply it.
    #[test]
    fn a_key_answers_only_with_the_approvals_scope() {
        assert_eq!(may_answer(&key(&["approvals"], None)), Ok(()));
        assert_eq!(may_answer(&key(&["run", "approvals"], None)), Ok(()));
        for scopes in [
            &["admin"][..],
            &["workflow"],
            &["run"],
            &["run", "workflow", "entity", "admin"],
            &[],
        ] {
            assert_eq!(
                may_answer(&key(scopes, None)),
                Err(Refusal::MissingApprovalsScope),
                "{scopes:?}"
            );
        }
        let no_key = Approver::Backend {
            api_key_id: String::new(),
            scopes: vec!["approvals".into()],
            named: None,
        };
        assert_eq!(may_answer(&no_key), Err(Refusal::Anonymous));
    }

    // PERM-117 (first form), PERM-76 (first form), PERM-85: the backend's
    // answer records the principal it named, the mapped user with the
    // provider as the channel, or the key itself, and the key is an actor.
    #[test]
    fn a_backend_answer_records_who_it_names_and_the_key() {
        let principal = recorded(&key(&["approvals"], Some(Named::Principal("u_1".into()))));
        assert_eq!(principal.decided_by, "u_1");
        assert_eq!(principal.channel, "api");
        assert_eq!(principal.actors, ["u_1", "key-1"]);

        let mapped = recorded(&key(
            &["approvals"],
            Some(Named::Channel {
                provider: "slack".into(),
                external_id: "T1/U1".into(),
                user_id: "u_2".into(),
            }),
        ));
        assert_eq!(mapped.decided_by, "u_2");
        assert_eq!(mapped.channel, "slack");
        assert_eq!(mapped.actors, ["u_2", "key-1"]);

        let nobody = recorded(&key(&["approvals"], None));
        assert_eq!(nobody.decided_by, "key-1");
        assert_eq!(nobody.channel, "api");
        assert_eq!(nobody.actors, ["key-1"]);

        let studio = recorded(&member("developer"));
        assert_eq!(studio.decided_by, "user-1");
        assert_eq!(studio.channel, "web");
    }
}
