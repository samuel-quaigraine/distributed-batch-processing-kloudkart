-- Redesign STEP 1: rejects keeps source_file and source_row (people read rejects) and adds the numeric
-- identity events uses (metadata only). Rows written before it have NULL in the three columns.
ALTER TABLE {ns}.rejects ADD COLUMN file_id INT COMMENT 'Number of source_file in source_files (the same number events.file_id uses).' AFTER source_row;
ALTER TABLE {ns}.rejects ADD COLUMN row_index BIGINT COMMENT 'Equal to source_row, under the name events uses.' AFTER file_id;
ALTER TABLE {ns}.rejects ADD COLUMN raw_key BIGINT COMMENT 'The exact raw row as one number: file_id times 2^32 plus row_index, as in events.raw_key.' AFTER row_index;
