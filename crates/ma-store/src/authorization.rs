// SPDX-License-Identifier: Apache-2.0

//! The single `AccessScope` to parameterized SQL compiler (ADR 0064).
//!
//! Handlers and store modules must push list/get filters through these helpers
//! instead of writing parallel authorization predicates. Values are always
//! bound through `sqlx::QueryBuilder`; identifiers come only from validated
//! [`ResourceTarget`] arguments.

use std::fmt;

use ma_domain::authorization::{AccessScope, ResourceType, ScopePredicate, Subject};
use sqlx::{Postgres, QueryBuilder};

use crate::StoreError;

/// Maximum identifier length accepted for table aliases and primary keys.
const MAX_IDENTIFIER_LEN: usize = 63;

/// Errors returned when a scope cannot be compiled safely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScopeCompileError {
    /// `AccessScope::PostFilter` is reserved for an external commercial policy
    /// engine and cannot be compiled by the built-in SQL path.
    PostFilterUnsupported,
    /// A table alias or primary-key identifier is not a safe SQL identifier.
    InvalidIdentifier(String),
}

impl fmt::Display for ScopeCompileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PostFilterUnsupported => formatter
                .write_str("PostFilter access scopes are not supported by the built-in compiler"),
            Self::InvalidIdentifier(identifier) => {
                write!(formatter, "invalid SQL identifier {identifier:?}")
            }
        }
    }
}

impl std::error::Error for ScopeCompileError {}

impl From<ScopeCompileError> for StoreError {
    fn from(error: ScopeCompileError) -> Self {
        Self::Invalid(error.to_string())
    }
}

/// Validated table alias, primary key, and resource type for scope compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceTarget<'a> {
    alias: &'a str,
    primary_key: &'a str,
    resource_type: ResourceType,
}

impl<'a> ResourceTarget<'a> {
    /// Builds a target from validated identifiers.
    pub fn new(
        alias: &'a str,
        primary_key: &'a str,
        resource_type: ResourceType,
    ) -> Result<Self, ScopeCompileError> {
        validate_identifier(alias)?;
        if alias.eq_ignore_ascii_case("g") {
            return Err(ScopeCompileError::InvalidIdentifier(alias.to_owned()));
        }
        validate_identifier(primary_key)?;
        Ok(Self {
            alias,
            primary_key,
            resource_type,
        })
    }

    /// Builds a target using the standard `id` primary key column.
    pub fn for_table(
        alias: &'a str,
        resource_type: ResourceType,
    ) -> Result<Self, ScopeCompileError> {
        Self::new(alias, "id", resource_type)
    }

    /// Table alias used to qualify columns.
    #[must_use]
    pub const fn alias(&self) -> &str {
        self.alias
    }

    /// Primary key column used for point filters and grant correlation.
    #[must_use]
    pub const fn primary_key(&self) -> &str {
        self.primary_key
    }

    /// Resource type stored in grant rows.
    #[must_use]
    pub const fn resource_type(&self) -> ResourceType {
        self.resource_type
    }
}

fn validate_identifier(identifier: &str) -> Result<(), ScopeCompileError> {
    let mut chars = identifier.chars();
    let valid_start = chars
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '_');
    let valid_rest = chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_');
    if identifier.is_empty() || identifier.len() > MAX_IDENTIFIER_LEN || !valid_start || !valid_rest
    {
        return Err(ScopeCompileError::InvalidIdentifier(identifier.to_owned()));
    }
    Ok(())
}

fn push_identifier(builder: &mut QueryBuilder<'_, Postgres>, alias: &str, column: &str) {
    builder.push(alias).push(".").push(column);
}

fn push_owner_is<'args>(
    builder: &mut QueryBuilder<'args, Postgres>,
    target: &ResourceTarget<'_>,
    subject_type: &'static str,
    subject_id: &'args str,
) {
    builder.push("(");
    push_identifier(builder, target.alias, "owner_subject_type");
    builder.push(" = ").push_bind(subject_type);
    builder.push(" AND ");
    push_identifier(builder, target.alias, "owner_subject_id");
    builder.push(" = ").push_bind(subject_id);
    builder.push(")");
}

fn push_owner_is_null(builder: &mut QueryBuilder<'_, Postgres>, target: &ResourceTarget<'_>) {
    push_identifier(builder, target.alias, "owner_subject_type");
    builder.push(" IS NULL");
}

fn push_has_grant(
    builder: &mut QueryBuilder<'_, Postgres>,
    target: &ResourceTarget<'_>,
    subjects: &[Subject],
    allowed_roles: &[String],
) {
    if subjects.is_empty() || allowed_roles.is_empty() {
        builder.push("FALSE");
        return;
    }
    let grantee_types: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_type.as_str().to_owned())
        .collect();
    let grantee_ids: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_id.clone())
        .collect();
    builder.push("EXISTS (SELECT 1 FROM resource_grants g WHERE ");
    push_identifier(builder, "g", "workspace_id");
    builder.push(" = ");
    push_identifier(builder, target.alias, "workspace_id");
    builder.push(" AND ");
    push_identifier(builder, "g", "resource_type");
    builder.push(" = ").push_bind(target.resource_type.as_str());
    builder.push(" AND ");
    push_identifier(builder, "g", "resource_id");
    builder.push(" = ");
    push_identifier(builder, target.alias, target.primary_key);
    builder.push(" AND ");
    crate::resource_access::grant_activity::push_active_grant_filter(builder);
    builder.push(" AND (g.grantee_type, g.grantee_id) IN (SELECT * FROM unnest(");
    builder.push_bind(grantee_types);
    builder.push("::text[], ");
    builder.push_bind(grantee_ids);
    builder.push("::text[])) AND g.role_ref = ANY(");
    builder.push_bind(allowed_roles.to_vec());
    builder.push("::text[]))");
}

fn push_predicate<'args>(
    builder: &mut QueryBuilder<'args, Postgres>,
    target: &ResourceTarget<'_>,
    predicate: &'args ScopePredicate,
) -> Result<(), ScopeCompileError> {
    match predicate {
        ScopePredicate::OwnerIs(subject) => {
            push_owner_is(
                builder,
                target,
                subject.subject_type.as_str(),
                subject.subject_id.as_str(),
            );
            Ok(())
        }
        ScopePredicate::OwnerIsNull => {
            push_owner_is_null(builder, target);
            Ok(())
        }
        ScopePredicate::HasGrant {
            subjects,
            allowed_roles,
        } => {
            push_has_grant(builder, target, subjects, allowed_roles);
            Ok(())
        }
        ScopePredicate::Or(predicates) => push_joined(builder, target, predicates, " OR ", false),
        ScopePredicate::And(predicates) => push_joined(builder, target, predicates, " AND ", true),
    }
}

fn push_joined<'args>(
    builder: &mut QueryBuilder<'args, Postgres>,
    target: &ResourceTarget<'_>,
    predicates: &'args [ScopePredicate],
    separator: &str,
    empty_value: bool,
) -> Result<(), ScopeCompileError> {
    match predicates {
        [] => {
            builder.push(if empty_value { "TRUE" } else { "FALSE" });
            Ok(())
        }
        [single] => push_predicate(builder, target, single),
        many => {
            builder.push("(");
            for (index, predicate) in many.iter().enumerate() {
                if index > 0 {
                    builder.push(separator);
                }
                push_predicate(builder, target, predicate)?;
            }
            builder.push(")");
            Ok(())
        }
    }
}

/// Pushes the compiled SQL fragment for `scope` onto `builder`.
///
/// Callers must propagate [`ScopeCompileError`]. `PostFilter` pushes `FALSE`
/// before returning the error so an accidentally ignored error fails closed.
pub fn push_access_scope<'args>(
    builder: &mut QueryBuilder<'args, Postgres>,
    scope: &'args AccessScope,
    target: &ResourceTarget<'_>,
) -> Result<(), ScopeCompileError> {
    match scope {
        AccessScope::All => {
            builder.push("TRUE");
            Ok(())
        }
        AccessScope::None => {
            builder.push("FALSE");
            Ok(())
        }
        AccessScope::Match(predicate) => push_predicate(builder, target, predicate),
        AccessScope::PostFilter { .. } => {
            builder.push("FALSE");
            Err(ScopeCompileError::PostFilterUnsupported)
        }
    }
}

/// Appends the point-read primary-key filter (`alias.primary_key = $id`).
pub fn push_resource_id_filter<'args>(
    builder: &mut QueryBuilder<'args, Postgres>,
    target: &ResourceTarget<'_>,
    resource_id: &'args str,
) {
    push_identifier(builder, target.alias, target.primary_key);
    builder.push(" = ").push_bind(resource_id);
}
