// SPDX-License-Identifier: Apache-2.0

//! Pagination cursor bounds for model list queries.

use crate::{MAX_MODEL_CURSOR_BYTES, ModelListQuery, ModelsError};

#[test]
fn cursor_validation_bounds_both_directions() {
    for query in [
        ModelListQuery {
            before_id: Some(String::new()),
            ..ModelListQuery::default()
        },
        ModelListQuery {
            before_id: Some("a".repeat(MAX_MODEL_CURSOR_BYTES + 1)),
            ..ModelListQuery::default()
        },
        ModelListQuery {
            after_id: Some(String::new()),
            ..ModelListQuery::default()
        },
        ModelListQuery {
            after_id: Some("a".repeat(MAX_MODEL_CURSOR_BYTES + 1)),
            ..ModelListQuery::default()
        },
    ] {
        let error = query.validate().expect_err("invalid cursor");
        assert!(matches!(error, ModelsError::InvalidRequest(_)), "{error:?}");
    }

    for cursor in ["a".to_owned(), "x".repeat(MAX_MODEL_CURSOR_BYTES)] {
        ModelListQuery {
            before_id: Some(cursor.clone()),
            ..ModelListQuery::default()
        }
        .validate()
        .expect("bounded before_id");
        ModelListQuery {
            after_id: Some(cursor),
            ..ModelListQuery::default()
        }
        .validate()
        .expect("bounded after_id");
    }
}
