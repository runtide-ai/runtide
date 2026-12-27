// SPDX-License-Identifier: Apache-2.0

//! Keyset pagination helpers shared by the list queries.

use sqlx::{Postgres, QueryBuilder};
use time::OffsetDateTime;

/// Appends the keyset cursor predicate for the composite `(created_at, id)` sort key.
///
/// The predicate is PostgreSQL's row comparison `(created_at, id) < ($1, $2)`, which
/// selects the rows strictly after the cursor for `ORDER BY created_at DESC, id DESC`.
/// Passing `ascending` flips both comparisons to `>` so the predicate matches
/// `ORDER BY created_at ASC, id ASC` instead. Each cursor value is bound exactly once.
pub(crate) fn push_composite_cursor<'q>(
    builder: &mut QueryBuilder<'q, Postgres>,
    created_at: OffsetDateTime,
    id: &'q str,
    ascending: bool,
) {
    builder.push(" AND (created_at, id) ");
    builder.push(if ascending { " > (" } else { " < (" });
    builder.push_bind(created_at);
    builder.push(", ");
    builder.push_bind(id);
    builder.push(")");
}

/// Appends the optional `created_at` range predicates for `column`.
///
/// Bounds are pushed in the fixed shared order `>=`, `>`, `<=`, `<` so callers
/// bind one parameter per present bound and keep the parameter order stable.
pub(crate) fn push_created_at_bounds(
    builder: &mut QueryBuilder<'_, Postgres>,
    column: &str,
    gte: Option<OffsetDateTime>,
    gt: Option<OffsetDateTime>,
    lte: Option<OffsetDateTime>,
    lt: Option<OffsetDateTime>,
) {
    if let Some(value) = gte {
        builder
            .push(" AND ")
            .push(column)
            .push(" >= ")
            .push_bind(value);
    }
    if let Some(value) = gt {
        builder
            .push(" AND ")
            .push(column)
            .push(" > ")
            .push_bind(value);
    }
    if let Some(value) = lte {
        builder
            .push(" AND ")
            .push(column)
            .push(" <= ")
            .push_bind(value);
    }
    if let Some(value) = lt {
        builder
            .push(" AND ")
            .push(column)
            .push(" < ")
            .push_bind(value);
    }
}
