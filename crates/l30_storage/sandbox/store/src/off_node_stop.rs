//! The off-node stop: `suspended` → `stopped` for a Kubernetes sandbox whose
//! node is gone, done in Postgres and object storage alone.
//!
//! A suspended Kubernetes sandbox is unplaced, and its only copy is the
//! durable full suspend artifact its pin names. The ordinary stop needs the
//! sandbox's pod, so for such a row it answers a retryable 503 and the
//! sandbox can't be stopped. When the node that last ran
//! it is gone, no node can hold a local copy of it either, so the control
//! plane can produce the stopped disk artifact itself: copy the artifact's
//! rootfs into a new disk prefix, then, in one transaction, re-pin the row to
//! that disk artifact, mark it `stopped`, and detach the full artifact's
//! storage locations so the storage sweeper deletes them.
//!
//! This module owns the two reads and the guarded write on `sandboxes`. The
//! api's sandbox controller drives the copy between them and owns the
//! transaction; the snapshot rows belong to `pplx-space-snapshot-store`.

use pplx_space_accounts::OrgId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::snapshot_is_current_local_artifact;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use sqlx::PgExecutor;
use time::OffsetDateTime;

/// The durable artifact an off-node stop copies from, and the row values the
/// commit re-checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffNodeStopCandidate {
    pub org_id: OrgId,
    /// The row's `lifecycle_changed_at` when it was read. The commit requires
    /// it unchanged, so a wake that claimed and reverted in between, which
    /// leaves the lifecycle and pin as they were, still loses.
    pub lifecycle_changed_at: OffsetDateTime,
    /// The row's pin, a `full` `suspend` artifact.
    pub pinned_artifact_id: LocalArtifactId,
    /// The newest ready snapshot row of that artifact.
    pub full_snapshot_id: SnapshotId,
    /// Its storage location's connection string, unvalidated.
    pub storage_connection_string: String,
}

/// Whether to read the candidate under a row lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateRead {
    /// A plain read, for deciding whether to start copying.
    Plain,
    /// `FOR UPDATE OF s`, inside the commit transaction. Every activation
    /// claims the row with a `suspended` → `restoring` CAS, so holding the
    /// lock fences them until the commit is decided. A fork reads the full
    /// artifact without claiming the row; the caller fences forks with the
    /// fork-source lock (`crate::fork_source_lifecycle`) before this one.
    Locked,
}

/// Read the off-node stop candidate of one sandbox. `None` when the row isn't
/// eligible, which sends the caller down the ordinary stop.
///
/// Eligible means all of:
///
/// * a Kubernetes row, `suspended`, with no active node, no restore lease and
///   no evacuation claim: nothing is restoring it or about to;
/// * not volume-encrypted. A BYOK artifact is sealed to its role, so its
///   rootfs can't be relabelled as a disk artifact by copying it;
/// * pinned to a `full` `suspend` artifact with a ready, unorphaned snapshot
///   row: the bytes the pin names are durable;
/// * no active execution;
/// * the node the row last ran on is gone: neither its placement's node nor
///   the newest execution's node has a `node_k8s` mapping. The terminate path
///   deletes the `nodes` row, which cascades to `node_k8s`. With the node gone,
///   no node holds a local copy that a later restart could prefer over the
///   disk artifact this writes, and none can publish a newer one. An
///   execution must name a node: without one, the absence checks would pass
///   on no evidence.
///
/// The start refusal of the stopped row this leaves
/// (`restore_source::RestoreSourcePlanRow::stopped_disk_off_node`) doesn't
/// repeat the node checks: it reads the `written_off_node` flag the caller
/// sets on the disk snapshot row it registers in the commit transaction.
///
/// Newest snapshot first, with an `sn.id` tiebreak: a retried backup of one
/// artifact mints a fresh `snapshots` row per attempt, so the pin can match
/// several rows.
pub async fn candidate(
    executor: impl PgExecutor<'_>,
    sandbox_id: SandboxId,
    read: CandidateRead,
) -> Result<Option<OffNodeStopCandidate>, sqlx::Error> {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    // Two whole statements rather than an interpolated lock clause; only the
    // trailing `FOR UPDATE OF s` differs.
    let query = match read {
        CandidateRead::Plain => sql!(format!(
            "SELECT s.org_id, s.lifecycle_changed_at, s.current_local_artifact_id,
                sn.id, ssl.storage_connection_string
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND s.managed_by = $2
            AND s.lifecycle = 'suspended'
            AND s.active_node_id IS NULL
            AND s.restore_lease_token IS NULL
            AND s.evacuation_restore_target IS NULL
            AND NOT COALESCE(s.volume_encryption, FALSE)
            AND s.current_local_artifact_kind = 'full'
            AND s.current_local_artifact_origin = 'suspend'
            AND {pinned}
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.active
            )
            AND NOT EXISTS (
                SELECT 1 FROM node_k8s nk WHERE nk.node_id = s.target_node_id
            )
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.k8s_node_name IS NOT NULL
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.k8s_node_name = (
                     SELECT ske.k8s_node_name
                       FROM sandbox_k8s_executions ske
                      WHERE ske.sandbox_id = s.id
                        AND ske.k8s_node_name IS NOT NULL
                      ORDER BY ske.generation DESC
                      LIMIT 1
                 )
            )
          ORDER BY sn.timestamp DESC, sn.id DESC
          LIMIT 1"
        )),
        CandidateRead::Locked => sql!(format!(
            "SELECT s.org_id, s.lifecycle_changed_at, s.current_local_artifact_id,
                sn.id, ssl.storage_connection_string
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND s.managed_by = $2
            AND s.lifecycle = 'suspended'
            AND s.active_node_id IS NULL
            AND s.restore_lease_token IS NULL
            AND s.evacuation_restore_target IS NULL
            AND NOT COALESCE(s.volume_encryption, FALSE)
            AND s.current_local_artifact_kind = 'full'
            AND s.current_local_artifact_origin = 'suspend'
            AND {pinned}
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.active
            )
            AND NOT EXISTS (
                SELECT 1 FROM node_k8s nk WHERE nk.node_id = s.target_node_id
            )
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.k8s_node_name IS NOT NULL
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.k8s_node_name = (
                     SELECT ske.k8s_node_name
                       FROM sandbox_k8s_executions ske
                      WHERE ske.sandbox_id = s.id
                        AND ske.k8s_node_name IS NOT NULL
                      ORDER BY ske.generation DESC
                      LIMIT 1
                 )
            )
          ORDER BY sn.timestamp DESC, sn.id DESC
          LIMIT 1
          FOR UPDATE OF s"
        )),
    };
    type Row = (OrgId, OffsetDateTime, LocalArtifactId, SnapshotId, String);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        // A bind, not a `'k8s'` literal: the label's spelling stays with
        // `SubstrateKind`.
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(executor)
        .await?;
    Ok(row.map(
        |(
            org_id,
            lifecycle_changed_at,
            pinned_artifact_id,
            full_snapshot_id,
            storage_connection_string,
        )| OffNodeStopCandidate {
            org_id,
            lifecycle_changed_at,
            pinned_artifact_id,
            full_snapshot_id,
            storage_connection_string,
        },
    ))
}

/// **Guarded transition.** Mark the row `stopped`, pinned to the `disk`
/// `stop` artifact `disk_artifact_id`, if it still holds `candidate`'s pin
/// and lifecycle clock. Returns whether the row was written; `false` is an
/// outcome (another writer moved the row), not an error.
///
/// The caller runs this in the transaction that read `candidate` with
/// [`CandidateRead::Locked`] and registers the disk snapshot row. The
/// statement re-checks the transition's own guard (lifecycle, placement,
/// restore lease, evacuation marker, pin and lifecycle clock), so a row that
/// moved since that read isn't written; the remaining eligibility, such as
/// encryption and the off-node proof, comes from the locked read.
pub async fn commit(
    executor: impl PgExecutor<'_>,
    sandbox_id: SandboxId,
    candidate: &OffNodeStopCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'stopped',
                current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = $1
            AND lifecycle = 'suspended'
            AND active_node_id IS NULL
            AND restore_lease_token IS NULL
            AND evacuation_restore_target IS NULL
            AND current_local_artifact_id = $3
            AND current_local_artifact_kind = 'full'
            AND lifecycle_changed_at = $4"
    ))
    .bind(sandbox_id)
    .bind(disk_artifact_id)
    .bind(candidate.pinned_artifact_id)
    .bind(candidate.lifecycle_changed_at)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Whether the row still holds `candidate`'s lifecycle window: `suspended`,
/// pinned to the same artifact, with the same `lifecycle_changed_at`.
///
/// A caller that lost [`commit`]'s race asks this before giving the disk
/// prefix it wrote to the storage sweeper. The prefix is named after the
/// window, so a later attempt in an open window copies into the same prefix
/// again; handing it to the sweeper then would delete bytes that attempt
/// registers. A closed window never recurs, so its prefix is garbage.
pub async fn window_open(
    executor: impl PgExecutor<'_>,
    sandbox_id: SandboxId,
    candidate: &OffNodeStopCandidate,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND current_local_artifact_id = $2
                AND lifecycle_changed_at = $3
         )"
    ))
    .bind(sandbox_id)
    .bind(candidate.pinned_artifact_id)
    .bind(candidate.lifecycle_changed_at)
    .fetch_one(executor)
    .await
}

#[cfg(test)]
mod tests;
