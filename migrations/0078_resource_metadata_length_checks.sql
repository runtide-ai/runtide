-- SPDX-License-Identifier: Apache-2.0

-- Defensive size bounds for caller-supplied display metadata. The HTTP upload
-- boundary enforces tighter byte limits (255 bytes for file filename/mime_type,
-- 255 characters for skill display_title); these NOT VALID checks catch any
-- write path that bypasses validation without failing the migration on legacy
-- rows while still enforcing the constraint for new and updated rows.
ALTER TABLE files
    ADD CONSTRAINT files_filename_length_check
    CHECK (char_length(filename) <= 1024) NOT VALID;

ALTER TABLE files
    ADD CONSTRAINT files_mime_type_length_check
    CHECK (char_length(mime_type) <= 1024) NOT VALID;

ALTER TABLE skills
    ADD CONSTRAINT skills_display_title_length_check
    CHECK (display_title IS NULL OR char_length(display_title) <= 255) NOT VALID;
