// SPDX-License-Identifier: Apache-2.0

//! Built-in and extensible resource-role registry.

use std::fmt;

use super::types::{Action, ResourceType};

/// Built-in read-only resource role.
pub const BUILTIN_VIEWER_ROLE: &str = "builtin:viewer";
/// Built-in view/use resource role.
pub const BUILTIN_OPERATOR_ROLE: &str = "builtin:operator";
/// Built-in view/use/edit resource role.
pub const BUILTIN_EDITOR_ROLE: &str = "builtin:editor";
/// Built-in all-resource-actions role.
pub const BUILTIN_MANAGER_ROLE: &str = "builtin:manager";

/// Errors from role registration and grant-role validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleRegistryError {
    /// The role reference was empty.
    EmptyRoleRef,
    /// A role with the same reference is already registered.
    DuplicateRole(String),
    /// `claim` is ownership management and cannot be granted by a resource role.
    ClaimNotAResourceRoleAction,
    /// The role reference is not registered.
    UnknownRole(String),
    /// The registered role grants no action supported by this resource type.
    RoleUnavailableForResource(String),
    /// A custom role must grant at least one resource-role action.
    EmptyRoleActions,
}

impl fmt::Display for RoleRegistryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyRoleRef => formatter.write_str("role reference must not be empty"),
            Self::DuplicateRole(role_ref) => {
                write!(
                    formatter,
                    "role reference {role_ref:?} is already registered"
                )
            }
            Self::ClaimNotAResourceRoleAction => {
                formatter.write_str("claim is not a resource-role action")
            }
            Self::UnknownRole(role_ref) => {
                write!(formatter, "unknown role reference {role_ref:?}")
            }
            Self::EmptyRoleActions => formatter.write_str("role must grant at least one action"),
            Self::RoleUnavailableForResource(role_ref) => {
                write!(
                    formatter,
                    "role reference {role_ref:?} grants no action for this resource type"
                )
            }
        }
    }
}

impl std::error::Error for RoleRegistryError {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RoleDefinition {
    role_ref: String,
    actions: Vec<Action>,
}

/// Maps `role_ref` values to resource action sets.
///
/// Built-in roles are always present. Custom roles register at startup and flow
/// into the same `roles_granting`/SQL compiler path without schema changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleRegistry {
    roles: Vec<RoleDefinition>,
}

impl Default for RoleRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl RoleRegistry {
    /// Creates a registry with the four built-in resource roles.
    #[must_use]
    pub fn new() -> Self {
        Self {
            roles: vec![
                RoleDefinition {
                    role_ref: BUILTIN_VIEWER_ROLE.to_owned(),
                    actions: vec![Action::View],
                },
                RoleDefinition {
                    role_ref: BUILTIN_OPERATOR_ROLE.to_owned(),
                    actions: vec![Action::View, Action::Use],
                },
                RoleDefinition {
                    role_ref: BUILTIN_EDITOR_ROLE.to_owned(),
                    actions: vec![Action::View, Action::Use, Action::Edit],
                },
                RoleDefinition {
                    role_ref: BUILTIN_MANAGER_ROLE.to_owned(),
                    actions: vec![
                        Action::View,
                        Action::Use,
                        Action::Edit,
                        Action::Delete,
                        Action::Share,
                    ],
                },
            ],
        }
    }

    /// Registers a custom resource role.
    pub fn register(
        &mut self,
        role_ref: impl Into<String>,
        actions: impl IntoIterator<Item = Action>,
    ) -> Result<(), RoleRegistryError> {
        let role_ref = role_ref.into();
        if role_ref.trim().is_empty() {
            return Err(RoleRegistryError::EmptyRoleRef);
        }
        if self.is_registered(&role_ref) {
            return Err(RoleRegistryError::DuplicateRole(role_ref));
        }
        let mut granted: Vec<Action> = Vec::new();
        for action in actions {
            if !action.is_resource_role_action() {
                return Err(RoleRegistryError::ClaimNotAResourceRoleAction);
            }
            if !granted.contains(&action) {
                granted.push(action);
            }
        }
        if granted.is_empty() {
            return Err(RoleRegistryError::EmptyRoleActions);
        }
        self.roles.push(RoleDefinition {
            role_ref,
            actions: granted,
        });
        Ok(())
    }

    /// Returns whether `role_ref` is registered.
    #[must_use]
    pub fn is_registered(&self, role_ref: &str) -> bool {
        self.roles.iter().any(|role| role.role_ref == role_ref)
    }

    /// Returns the actions `role_ref` grants for `resource_type`, or `None` when
    /// the role reference is unknown.
    ///
    /// Actions the resource type does not support are absent. An unknown role
    /// grants nothing; callers validating grant creation use
    /// [`Self::validate_for_resource`].
    #[must_use]
    pub fn actions_for_resource(
        &self,
        resource_type: ResourceType,
        role_ref: &str,
    ) -> Option<Vec<Action>> {
        let role = self.roles.iter().find(|role| role.role_ref == role_ref)?;
        Some(
            role.actions
                .iter()
                .copied()
                .filter(|action| {
                    action.is_resource_role_action() && resource_type.supports_action(*action)
                })
                .collect(),
        )
    }

    /// Validates that `role_ref` is registered and grants at least one action
    /// for `resource_type`.
    pub fn validate_for_resource(
        &self,
        resource_type: ResourceType,
        role_ref: &str,
    ) -> Result<(), RoleRegistryError> {
        let Some(actions) = self.actions_for_resource(resource_type, role_ref) else {
            return Err(RoleRegistryError::UnknownRole(role_ref.to_owned()));
        };
        if actions.is_empty() {
            return Err(RoleRegistryError::RoleUnavailableForResource(
                role_ref.to_owned(),
            ));
        }
        Ok(())
    }

    /// Returns whether `role_ref` grants `action` for `resource_type`.
    #[must_use]
    pub fn grants(&self, resource_type: ResourceType, role_ref: &str, action: Action) -> bool {
        if !action.is_resource_role_action() || !resource_type.supports_action(action) {
            return false;
        }
        self.actions_for_resource(resource_type, role_ref)
            .is_some_and(|actions| actions.contains(&action))
    }

    /// Returns role references granting `action` for `resource_type` in
    /// registration order (built-ins first: viewer, operator, editor, manager).
    ///
    /// Unknown role references never participate; `claim` always returns an
    /// empty list because it is not a resource-role action.
    #[must_use]
    pub fn roles_granting(&self, resource_type: ResourceType, action: Action) -> Vec<String> {
        if !action.is_resource_role_action() || !resource_type.supports_action(action) {
            return Vec::new();
        }
        self.roles
            .iter()
            .filter(|role| role.actions.contains(&action))
            .map(|role| role.role_ref.clone())
            .collect()
    }
}
