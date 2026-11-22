-- Roll back the images that read and write this column, then run this.
-- Dropping it while sandboxes stopped off-node still exist lets their start
-- pin a pod to the node name their executions recorded, which is gone or a
-- replacement that doesn't hold the disk.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE snapshots
    DROP COLUMN written_off_node;
