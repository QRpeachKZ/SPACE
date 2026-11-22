//! Stopping a suspended Kubernetes sandbox whose node is gone, without a node.
//!
//! The ordinary stop of a `suspended` row with no pod has no runtime to ask,
//! so it answers a retryable 503 and the row stays `suspended`. When the node
//! that last ran it is gone, the control plane can
//! write the stopped disk artifact itself: the full suspend artifact's rootfs
//! object is already the disk a stop would publish. This copies that object
//! server-side into a new disk prefix with a projected `metadata.json`, then
//! in one transaction registers the disk snapshot row, moves the sandbox to
//! `stopped` pinned to it, and hands the full artifact's prefixes to the
//! storage sweeper.
//!
//! The copy runs before the transaction, so it can't hold a row lock across
//! object-store calls. The transaction re-reads the candidate under
//! `FOR UPDATE` and commits only if nothing moved; every activation claims
//! the row with a `suspended` → `restoring` CAS, so a wake either finishes its
//! claim first and this loses, or waits for this to commit and finds the row
//! `stopped`. A fork reads the full artifact without claiming the row, so
//! the transaction first takes the fork-source lock a delete takes, and
//! leaves the artifact alone while a fork of the sandbox is queued or
//! running.
//!
//! The disk ids are derived from the pinned artifact and the row's lifecycle
//! clock, the two values that define its lifecycle window, so a retried
//! attempt in one window copies into the same prefix instead of leaking a
//! new one each time, even when it reads a newer backup of the same pin.
//!
//! [`SandboxController::with_off_node_stop`](super::SandboxController::with_off_node_stop)
//! enables it; without that the stop takes the ordinary path.

use std::sync::Arc;

use futures_util::future::BoxFuture;
use pplx_space_artifact_model::{ExactStorageUri, SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::off_node_stop::{self, CandidateRead, OffNodeStopCandidate};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::controllers::ControllerError;

/// The `metadata.json` schema version whose `execution` block the projection
/// carries over. Older artifacts take the ordinary stop.
const SNAPSHOT_METADATA_VERSION: u64 = 2;

/// The `rootfs_diff_format` that names the `rootfs.btrfs-send` object.
const ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1: &str = "btrfs-send-v1";

/// An object-store operation failed.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct OffNodeStopObjectsError(pub String);

/// The four object-store operations the off-node stop needs, on the files of
/// one snapshot prefix.
///
/// A trait object rather than a generic so [`SandboxController`] stays one
/// concrete type: the cluster controller plugs in S3, tests plug in a map.
/// The methods return [`BoxFuture`] because `async fn` in a trait isn't
/// usable through `dyn` yet; the `'a` lifetime ties each future to the
/// borrowed arguments it reads.
///
/// [`SandboxController`]: super::SandboxController
pub trait OffNodeStopObjects: Send + Sync + 'static {
    /// The stored size of `file` under `prefix`, or `None` when it's absent.
    fn size<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Option<u64>, OffNodeStopObjectsError>>;

    /// The decoded bytes of a small `file` under `prefix`. A node may have
    /// zstd-compressed it on upload; the implementation undoes that.
    fn read<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Vec<u8>, OffNodeStopObjectsError>>;

    /// Copy `file` from `source` to `dest` server-side; `size` is its stored
    /// size from [`Self::size`].
    fn copy<'a>(
        &'a self,
        source: &'a StorageUri,
        dest: &'a StorageUri,
        file: SnapshotFile,
        size: u64,
    ) -> BoxFuture<'a, Result<(), OffNodeStopObjectsError>>;

    /// Write `body` as `file` under `prefix`, replacing any object there.
    fn write<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), OffNodeStopObjectsError>>;
}

/// The object key of `file` under `prefix`.
pub fn object_key(prefix: &StorageUri, file: SnapshotFile) -> String {
    if prefix.key_prefix.is_empty() {
        file.file_name().to_string()
    } else {
        format!("{}/{}", prefix.key_prefix, file.file_name())
    }
}

/// The enabled off-node stop: its object store.
#[derive(Clone)]
pub struct OffNodeStop {
    // `Arc<dyn ...>` so cloning the controller shares one store instead of
    // requiring the store itself to be `Clone`.
    objects: Arc<dyn OffNodeStopObjects>,
}

/// What [`OffNodeStop::try_stop`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffNodeStopOutcome {
    /// The row is `stopped`, pinned to the new disk artifact.
    Stopped,
    /// The row isn't eligible, a fork depends on its full artifact, or
    /// writing its disk failed; the caller stops it the ordinary way.
    /// Nothing was committed, though a failed write may have left bytes
    /// under the disk prefix.
    NotEligible,
}

impl OffNodeStop {
    pub fn new(objects: Arc<dyn OffNodeStopObjects>) -> Self {
        Self { objects }
    }

    pub(crate) async fn try_stop(
        &self,
        pool: &PgPool,
        sandbox_id: SandboxId,
    ) -> Result<OffNodeStopOutcome, ControllerError> {
        let Some(candidate) = off_node_stop::candidate(pool, sandbox_id, CandidateRead::Plain)
            .await
            .map_err(|error| db_error("read the off-node stop candidate", &error))?
        else {
            return Ok(OffNodeStopOutcome::NotEligible);
        };
        if self.fork_active(pool, sandbox_id).await? {
            return Ok(OffNodeStopOutcome::NotEligible);
        }
        let Some(plan) = CopyPlan::new(sandbox_id, &candidate) else {
            tracing::warn!(
                %sandbox_id,
                snapshot_id = %candidate.full_snapshot_id,
                "off-node stop skipped: the suspend artifact's location isn't a per-attempt prefix"
            );
            return Ok(OffNodeStopOutcome::NotEligible);
        };
        let rootfs_size = match self.write_disk(sandbox_id, &candidate, &plan).await {
            Ok(Some(rootfs_size)) => rootfs_size,
            Ok(None) => return Ok(OffNodeStopOutcome::NotEligible),
            Err(error) => {
                // The ordinary stop answers this row a retryable 503 and
                // leaves it `suspended`, so the lifecycle window stays open
                // and a retried stop rewrites the same disk prefix. Nothing
                // registers the copied bytes for the sweeper while another
                // attempt may still own them: the sweeper doesn't check
                // whether a live snapshot row shares a prefix before
                // deleting it, so an orphan registered now could delete a
                // concurrent winner's disk. If the window closes some other
                // way, such as a wake, nothing reuses the prefix and it
                // leaks: at most one per window.
                tracing::warn!(
                    %sandbox_id,
                    snapshot_id = %candidate.full_snapshot_id,
                    %error,
                    "off-node stop skipped: writing the disk artifact failed"
                );
                return Ok(OffNodeStopOutcome::NotEligible);
            }
        };

        match self
            .commit(pool, sandbox_id, &candidate, &plan, rootfs_size)
            .await?
        {
            CommitOutcome::Committed => return Ok(OffNodeStopOutcome::Stopped),
            // A fork that froze the full artifact started while this copied.
            // The copy stays under the disk prefix, as after an object-store
            // failure above.
            CommitOutcome::ForkActive => return Ok(OffNodeStopOutcome::NotEligible),
            CommitOutcome::Lost => {}
        }
        self.release_lost_prefix(pool, sandbox_id, &candidate, &plan)
            .await?;
        Err(ControllerError::service_unavailable(
            "the sandbox changed while its stopped disk was being written; retry the stop",
        ))
    }

    /// Whether a queued or running fork of the sandbox may have frozen the
    /// full artifact this would retire. Read before copying, so such a stop
    /// takes the ordinary path without writing anything; [`Self::commit`]
    /// checks again under the lock.
    async fn fork_active(
        &self,
        pool: &PgPool,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        let mut tx = pool
            .begin()
            .await
            .map_err(|error| db_error("begin the off-node stop fork check", &error))?;
        lock_fork_source_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
        // `tx` is dropped unwritten at the end of this function, which rolls
        // it back and releases the transaction-scoped advisory lock.
        active_fork_source_operation_exists(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("check for an active fork", &error))
    }

    /// Copy the rootfs into the disk prefix and write its `metadata.json`
    /// last, as the publication marker. Returns the rootfs's logical size, or
    /// `Ok(None)` when the full artifact's metadata can't project to a disk.
    async fn write_disk(
        &self,
        sandbox_id: SandboxId,
        candidate: &OffNodeStopCandidate,
        plan: &CopyPlan,
    ) -> Result<Option<u64>, OffNodeStopObjectsError> {
        let metadata = self
            .objects
            .read(plan.source.parsed(), SnapshotFile::Metadata)
            .await?;
        let projection = match project_disk_metadata(
            &metadata,
            sandbox_id,
            candidate,
            plan.disk_artifact_id,
        ) {
            Ok(projection) => projection,
            Err(reason) => {
                tracing::warn!(
                    %sandbox_id,
                    snapshot_id = %candidate.full_snapshot_id,
                    reason,
                    "off-node stop skipped: the suspend artifact's metadata can't project to a disk"
                );
                return Ok(None);
            }
        };
        let size = self
            .objects
            .size(plan.source.parsed(), projection.rootfs)
            .await?
            .ok_or_else(|| {
                OffNodeStopObjectsError(format!("no {} object", projection.rootfs.file_name()))
            })?;
        self.objects
            .copy(
                plan.source.parsed(),
                plan.dest.parsed(),
                projection.rootfs,
                size,
            )
            .await?;
        self.objects
            .write(
                plan.dest.parsed(),
                SnapshotFile::Metadata,
                // Moved, not cloned: `projection` isn't used for its bytes
                // again, only for the `Copy` size read after this.
                projection.metadata,
            )
            .await?;
        Ok(Some(projection.rootfs_size))
    }

    /// Register the disk snapshot, stop and re-pin the row, and retire the
    /// full artifact, if the row still holds `candidate` and no fork depends
    /// on it. Anything but [`CommitOutcome::Committed`] rolls everything
    /// back.
    ///
    /// The fork-source lock comes first, then the row lock, the order a
    /// delete takes them in (`begin_delete_against_active_fork`). A fork
    /// freezes a snapshot row and location of the artifact this retires, so
    /// retiring it under a running fork would fail the fork's copy.
    async fn commit(
        &self,
        pool: &PgPool,
        sandbox_id: SandboxId,
        candidate: &OffNodeStopCandidate,
        plan: &CopyPlan,
        rootfs_size: u64,
    ) -> Result<CommitOutcome, ControllerError> {
        let mut tx = pool
            .begin()
            .await
            .map_err(|error| db_error("begin the off-node stop", &error))?;
        lock_fork_source_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
        if active_fork_source_operation_exists(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("check for an active fork", &error))?
        {
            return Ok(CommitOutcome::ForkActive);
        }
        let locked = off_node_stop::candidate(&mut *tx, sandbox_id, CandidateRead::Locked)
            .await
            .map_err(|error| db_error("lock the off-node stop candidate", &error))?;
        if locked.as_ref() != Some(candidate) {
            return Ok(CommitOutcome::Lost);
        }
        let full = pplx_space_snapshot_store::get(&mut *tx, candidate.full_snapshot_id)
            .await
            .map_err(|error| {
                ControllerError::internal(format!("failed to load the suspend snapshot: {error}"))
            })?
            .ok_or_else(|| {
                ControllerError::internal("the locked suspend snapshot disappeared".to_string())
            })?;
        let artifact = SnapshotArtifact::new(
            Some(plan.disk_artifact_id),
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            None,
        )
        .map_err(|error| ControllerError::internal(format!("disk artifact identity: {error}")))?;
        let mut snapshot = NewSnapshot::new(
            plan.disk_snapshot_id,
            sandbox_id,
            SnapshotKind::Disk,
            SnapshotState::Ready,
            candidate.org_id,
            plan.dest.clone(),
        )
        .with_resources(full.vcpu(), full.memory_mib())
        .with_size_bytes(i64::try_from(rootfs_size).ok())
        .with_template(full.template_id().cloned(), full.content_hash().cloned())
        .with_artifact(artifact)
        .with_generation(full.generation())
        // The start refusal of the row this leaves keys on this flag
        // (`restore_source::RestoreSourcePlanRow::stopped_disk_off_node`).
        .written_off_node();
        if let Some(execution) = full.execution_metadata() {
            // A disk carries no vCPU state, so no capture CPU constrains where
            // it boots.
            snapshot = snapshot.with_execution_metadata(execution.clone().with_host_cpu(None));
        }
        pplx_space_snapshot_store::insert(&mut tx, &snapshot)
            .await
            .map_err(|error| {
                ControllerError::internal(format!("failed to register the disk snapshot: {error}"))
            })?;
        if !off_node_stop::commit(&mut *tx, sandbox_id, candidate, plan.disk_artifact_id)
            .await
            .map_err(|error| db_error("stop the sandbox", &error))?
        {
            return Ok(CommitOutcome::Lost);
        }
        pplx_space_snapshot_store::orphan::orphan_artifact_snapshots(
            &mut tx,
            sandbox_id,
            candidate.pinned_artifact_id,
            ArtifactKind::Full,
        )
        .await
        .map_err(|error| db_error("retire the suspend artifact", &error))?;
        tx.commit()
            .await
            .map_err(|error| db_error("commit the off-node stop", &error))?;
        Ok(CommitOutcome::Committed)
    }

    /// After a lost commit, give the disk prefix to the storage sweeper unless
    /// another attempt may still use it.
    ///
    /// Two cases keep it. While the lifecycle window is still open, a later
    /// attempt derives the same prefix and copies into it again. And a
    /// concurrent attempt that won registered a snapshot row for it, which
    /// [`pplx_space_snapshot_store::orphan::orphan_unowned_location`] checks
    /// in the same statement that registers the orphan.
    async fn release_lost_prefix(
        &self,
        pool: &PgPool,
        sandbox_id: SandboxId,
        candidate: &OffNodeStopCandidate,
        plan: &CopyPlan,
    ) -> Result<(), ControllerError> {
        let window_open = off_node_stop::window_open(pool, sandbox_id, candidate)
            .await
            .map_err(|error| db_error("re-read the lifecycle window", &error))?;
        if window_open {
            return Ok(());
        }
        pplx_space_snapshot_store::orphan::orphan_unowned_location(
            pool,
            plan.disk_snapshot_id,
            &plan.dest,
            candidate.org_id,
        )
        .await
        .map_err(|error| db_error("hand the disk prefix to the sweeper", &error))?;
        Ok(())
    }
}

/// What [`OffNodeStop::commit`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitOutcome {
    Committed,
    /// The row moved since it was read.
    Lost,
    /// A fork of the sandbox is queued or running.
    ForkActive,
}

/// Where the copy reads and writes, and the ids it registers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CopyPlan {
    source: ExactStorageUri,
    dest: ExactStorageUri,
    disk_snapshot_id: SnapshotId,
    disk_artifact_id: LocalArtifactId,
}

impl CopyPlan {
    /// `None` when the candidate's location isn't the
    /// `.../<sandbox_id>/<snapshot_id>` prefix a node uploads each attempt
    /// under. The destination swaps the last segment for the disk snapshot
    /// id, so a location of any other shape could address another artifact.
    fn new(sandbox_id: SandboxId, candidate: &OffNodeStopCandidate) -> Option<Self> {
        let source = ExactStorageUri::parse(&candidate.storage_connection_string).ok()?;
        let attempt_suffix = format!("{sandbox_id}/{}", candidate.full_snapshot_id);
        let key_prefix = source.parsed().key_prefix.as_str();
        let parent = if key_prefix == attempt_suffix {
            ""
        } else {
            key_prefix.strip_suffix(&format!("/{attempt_suffix}"))?
        };
        let disk_snapshot_id = SnapshotId::from_uuid(derived_id(candidate, b"snapshot"));
        let disk_artifact_id = LocalArtifactId::from_uuid(derived_id(candidate, b"artifact"));
        let disk_suffix = format!("{sandbox_id}/{disk_snapshot_id}");
        let mut dest = source.parsed().clone();
        dest.key_prefix = if parent.is_empty() {
            disk_suffix
        } else {
            format!("{parent}/{disk_suffix}")
        };
        let dest = ExactStorageUri::parse(&dest.to_string()).ok()?;
        Some(Self {
            source,
            dest,
            disk_snapshot_id,
            disk_artifact_id,
        })
    }
}

/// A UUID that only this candidate's lifecycle window derives: version 5,
/// namespaced by the pinned artifact id, named by `kind` and the window's
/// `lifecycle_changed_at`.
///
/// Not by the full snapshot id: a retried backup of the pinned artifact
/// mints a new snapshot row, and an attempt that read the older row would
/// otherwise leave its copy under a prefix no later attempt in the window
/// derives. Every backup of one pin carries that one artifact's rootfs, so
/// two attempts copying into one prefix write the same disk.
fn derived_id(candidate: &OffNodeStopCandidate, kind: &[u8]) -> Uuid {
    let mut name = b"off-node-stop/".to_vec();
    name.extend_from_slice(kind);
    name.push(b'/');
    name.extend_from_slice(
        candidate
            .lifecycle_changed_at
            .unix_timestamp_nanos()
            .to_string()
            .as_bytes(),
    );
    Uuid::new_v5(&candidate.pinned_artifact_id.as_uuid(), &name)
}

/// The disk artifact's `metadata.json` and the rootfs object it describes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DiskProjection {
    metadata: Vec<u8>,
    rootfs: SnapshotFile,
    rootfs_size: u64,
}

/// Project the full artifact's `metadata.json` onto the disk artifact, the
/// way a fork projects a disk: same rootfs and environment, `disk` `stop`
/// identity, sizes of the rootfs alone, and nothing that names the full
/// artifact's node-local bundle. Fields this doesn't know are kept.
///
/// `Err` names why the artifact can't be projected; the caller then stops
/// the ordinary way.
fn project_disk_metadata(
    bytes: &[u8],
    sandbox_id: SandboxId,
    candidate: &OffNodeStopCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<DiskProjection, &'static str> {
    let mut metadata: Value = serde_json::from_slice(bytes).map_err(|_| "not JSON")?;
    let object = metadata.as_object_mut().ok_or("not a JSON object")?;
    if object.get("version").and_then(Value::as_u64) != Some(SNAPSHOT_METADATA_VERSION) {
        return Err("unsupported metadata version");
    }
    if object.get("sandbox_id").and_then(Value::as_str) != Some(sandbox_id.to_string().as_str()) {
        return Err("metadata names another sandbox");
    }
    if object.get("encrypted").and_then(Value::as_bool) == Some(true) {
        return Err("encrypted artifact");
    }
    if object.get("artifact_kind").and_then(Value::as_str) != Some(ArtifactKind::Full.as_str()) {
        return Err("not a full artifact");
    }
    let pinned = object
        .get("local_artifact_id")
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok());
    if pinned != Some(candidate.pinned_artifact_id.as_uuid()) {
        return Err("metadata names another local artifact");
    }
    let rootfs_size = object
        .get("rootfs_size_bytes")
        .and_then(Value::as_u64)
        .ok_or("rootfs size unknown")?;
    let rootfs = match object.get("rootfs_diff_format") {
        None | Some(Value::Null) => SnapshotFile::Rootfs,
        Some(Value::String(format)) if format == ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1 => {
            SnapshotFile::RootfsBtrfsSend
        }
        Some(_) => return Err("unknown rootfs format"),
    };
    let execution: SnapshotExecutionMetadata = object
        .get("execution")
        .cloned()
        .map(serde_json::from_value)
        .ok_or("no execution metadata")?
        .map_err(|_| "invalid execution metadata")?;
    let execution = serde_json::to_value(execution.with_host_cpu(None))
        .map_err(|_| "invalid execution metadata")?;

    object.insert("execution".to_string(), execution);
    object.insert("size_bytes".to_string(), rootfs_size.into());
    object.insert(
        "artifact_kind".to_string(),
        ArtifactKind::Disk.as_str().into(),
    );
    object.insert(
        "artifact_origin".to_string(),
        ArtifactOrigin::Stop.as_str().into(),
    );
    object.insert(
        "local_artifact_id".to_string(),
        disk_artifact_id.to_string().into(),
    );
    // The disk has the stream, never the full artifact's node-local bundle.
    object.remove("rootfs_send_source_id");
    object.remove("artifact_snapshot_name");
    let metadata = serde_json::to_vec_pretty(&metadata).map_err(|_| "unserializable")?;
    Ok(DiskProjection {
        metadata,
        rootfs,
        rootfs_size,
    })
}

fn db_error(what: &str, error: &sqlx::Error) -> ControllerError {
    crate::controllers::db_contention_error(&format!("failed to {what}"), error)
}

#[cfg(test)]
mod tests;
