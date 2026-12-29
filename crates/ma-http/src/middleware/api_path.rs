// SPDX-License-Identifier: Apache-2.0

//! One shared parse of the request path for every route decision in the
//! middleware pipeline.

/// API request path with its route segments parsed once.
///
/// Leading and trailing empty segments are dropped and a single leading `v1`
/// segment is removed, so route matching sees the API surface regardless of the
/// versioned mount point. Built once per request at the pipeline entry and
/// borrowed by every helper that needs the route shape.
#[derive(Debug)]
pub(super) struct ApiPath<'a> {
    path: &'a str,
    segments: Vec<&'a str>,
}

impl<'a> ApiPath<'a> {
    pub(super) fn new(path: &'a str) -> Self {
        let mut parts = path.split('/').filter(|part| !part.is_empty());
        let first = parts.next().filter(|part| *part != "v1");
        Self {
            path,
            segments: first.into_iter().chain(parts).collect(),
        }
    }

    /// The request path exactly as received, including any `/v1` prefix.
    pub(super) fn path(&self) -> &'a str {
        self.path
    }

    /// Route segments with the leading `v1` segment removed.
    pub(super) fn segments(&self) -> &[&'a str] {
        &self.segments
    }

    /// The final route segment, or `None` for the API root.
    pub(super) fn last_segment(&self) -> Option<&'a str> {
        self.segments.last().copied()
    }
}
