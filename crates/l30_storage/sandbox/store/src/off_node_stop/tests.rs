use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{CandidateRead, OffNodeStopCandidate, candidate, commit, window_open};

const GONE_NODE_NAME: &str = "worker-gone";

/// An eligible row: a Kubernetes sandbox suspended off its node, pinned to a
/// full suspend artifact with one ready snapshot, whose last execution ran on
/// a node that no longer has a `node_k8s` mapping.
struct Fixture {
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    snapshot_id: SnapshotId,
    target_node_id: NodeId,
}

impl Fixture {
    async fn insert(pool: &PgPool) -> TestResult<Self> {
        let sandbox_id = SandboxId::new();
        let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
        let target_node_id = NodeId::new();
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement,
                 target_node_id, network_policy_generation,
                 current_local_artifact_id, current_local_artifact_kind,
                 current_local_artifact_origin)
             VALUES ($1, $2::UUID, $3::UUID, $4, 'suspended', 'unplaced',
                     $5, 1, $6, 'full', 'suspend')"
        ))
        .bind(sandbox_id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(SubstrateKind::Kubernetes)
        .bind(target_node_id)
        .bind(artifact_id)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name,
                 state, active, terminated_at)
             VALUES ($1, 1, $2, 'space-sandboxes', $3, 'terminated', FALSE,
                     NOW() - INTERVAL '1 hour')"
        ))
        .bind(sandbox_id)
        .bind(format!("sbx-{sandbox_id}"))
        .bind(GONE_NODE_NAME)
        .execute(pool)
        .await?;
        let snapshot_id = insert_snapshot(pool, sandbox_id, artifact_id, "1 hour").await?;
        Ok(Self {
            sandbox_id,
            artifact_id,
            snapshot_id,
            target_node_id,
        })
    }

    async fn read(&self, pool: &PgPool) -> TestResult<Option<OffNodeStopCandidate>> {
        Ok(candidate(pool, self.sandbox_id, CandidateRead::Plain).await?)
    }
}

/// A ready full suspend snapshot of `artifact_id`, taken `age` ago, with one
/// unorphaned storage location named after it.
async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age: &str,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', 'ready', NOW() - $3::INTERVAL, $4, 'full',
                 'suspend', $5::UUID)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(age)
    .bind(artifact_id)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(snapshot_id)
    .bind(storage_uri(sandbox_id, snapshot_id))
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

fn storage_uri(sandbox_id: SandboxId, snapshot_id: SnapshotId) -> String {
    format!("s3://test-bucket/suspend_snapshots/00/{sandbox_id}/{snapshot_id}?region=us-east-1")
}

async fn insert_node(pool: &PgPool, node_id: NodeId, k8s_node_name: &str) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.40'::INET, 'worker', 'k8s', 'ready')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, $2)"
    ))
    .bind(node_id)
    .bind(k8s_node_name)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn eligible_row_names_its_pinned_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;

    let read = fixture.read(&db.pool).await?.expect("eligible");

    assert_eq!(read.pinned_artifact_id, fixture.artifact_id);
    assert_eq!(read.full_snapshot_id, fixture.snapshot_id);
    assert_eq!(
        read.storage_connection_string,
        storage_uri(fixture.sandbox_id, fixture.snapshot_id)
    );
    Ok(())
}

#[tokio::test]
async fn newest_snapshot_of_the_pin_wins() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let newer = insert_snapshot(
        &db.pool,
        fixture.sandbox_id,
        fixture.artifact_id,
        "1 minute",
    )
    .await?;
    // Another artifact's snapshot, newer still, isn't the pin.
    insert_snapshot(
        &db.pool,
        fixture.sandbox_id,
        LocalArtifactId::from_uuid(Uuid::now_v7()),
        "1 second",
    )
    .await?;

    let read = fixture.read(&db.pool).await?.expect("eligible");

    assert_eq!(read.full_snapshot_id, newer);
    Ok(())
}

/// Each statement takes the eligible fixture out of eligibility one way.
/// `$1` is the sandbox id, `$2` its pinned snapshot id.
const DISQUALIFIERS: &[(&str, &str)] = &[
    (
        "not kubernetes",
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "not suspended",
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "restore lease",
        "UPDATE sandboxes
            SET lifecycle = 'restoring', restore_lease_token = gen_random_uuid(),
                restore_lease_expires_at = NOW() + INTERVAL '1 minute'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "evacuation claim",
        "UPDATE sandboxes SET evacuation_restore_target = 'started'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "volume encrypted",
        "UPDATE sandboxes SET volume_encryption = TRUE WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "pinned to a disk artifact",
        "UPDATE sandboxes
            SET current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "unpinned",
        "UPDATE sandboxes
            SET current_local_artifact_id = NULL, current_local_artifact_kind = NULL,
                current_local_artifact_origin = NULL
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "snapshot not ready",
        "UPDATE snapshots SET state = 'creating' WHERE id = $2 AND $1::UUID IS NOT NULL",
    ),
    (
        "location orphaned",
        "UPDATE snapshot_storage_locations SET snapshot_id = NULL, orphaned_at = NOW()
          WHERE snapshot_id = $2 AND $1::UUID IS NOT NULL",
    ),
    (
        "active execution",
        "UPDATE sandbox_k8s_executions SET active = TRUE, terminated_at = NULL
          WHERE sandbox_id = $1 AND $2::UUID IS NOT NULL",
    ),
];

#[tokio::test]
async fn each_disqualifier_makes_the_row_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for (name, statement) in DISQUALIFIERS {
        let fixture = Fixture::insert(&db.pool).await?;
        sqlx::query(sqlx::AssertSqlSafe(sql!(*statement)))
            .bind(fixture.sandbox_id)
            .bind(fixture.snapshot_id)
            .execute(&db.pool)
            .await?;
        assert_eq!(fixture.read(&db.pool).await?, None, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn active_node_makes_the_row_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = target_node_id WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;

    assert_eq!(fixture.read(&db.pool).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_live_target_node_makes_the_row_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    insert_node(&db.pool, fixture.target_node_id, "worker-target").await?;

    assert_eq!(fixture.read(&db.pool).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_live_last_execution_node_makes_the_row_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    insert_node(&db.pool, NodeId::new(), GONE_NODE_NAME).await?;

    assert_eq!(fixture.read(&db.pool).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_row_whose_executions_name_no_node_is_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    assert!(fixture.read(&db.pool).await?.is_some());
    // No node in the history means nothing to prove gone.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET k8s_node_name = NULL WHERE sandbox_id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;

    assert_eq!(fixture.read(&db.pool).await?, None);
    Ok(())
}

#[tokio::test]
async fn only_the_newest_execution_node_counts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    // An older execution ran on a node that's still up; the newest didn't.
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name,
             state, active, terminated_at)
         VALUES ($1, 0, 'sbx-old', 'space-sandboxes', 'worker-live',
                 'terminated', FALSE, NOW() - INTERVAL '1 day')"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;
    insert_node(&db.pool, NodeId::new(), "worker-live").await?;

    assert!(fixture.read(&db.pool).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn commit_stops_and_repins_the_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    let mut tx = db.pool.begin().await?;
    let read = candidate(&mut *tx, fixture.sandbox_id, CandidateRead::Locked)
        .await?
        .expect("eligible");

    assert!(commit(&mut *tx, fixture.sandbox_id, &read, disk).await?);
    tx.commit().await?;

    let row: (String, String, Uuid, String, String) = sqlx::query_as(sql!(
        "SELECT lifecycle, placement, current_local_artifact_id,
                current_local_artifact_kind, current_local_artifact_origin
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        row,
        (
            "stopped".to_string(),
            "unplaced".to_string(),
            disk.as_uuid(),
            "disk".to_string(),
            "stop".to_string()
        )
    );
    assert!(!window_open(&db.pool, fixture.sandbox_id, &read).await?);
    Ok(())
}

#[tokio::test]
async fn commit_loses_to_a_wake_that_reverted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let read = fixture.read(&db.pool).await?.expect("eligible");
    // A wake claimed the row and a failed restore put it back: same lifecycle
    // and pin, a newer lifecycle clock.
    for lifecycle in ["restoring", "suspended"] {
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(fixture.sandbox_id)
            .bind(lifecycle)
            .execute(&db.pool)
            .await?;
    }

    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(!commit(&db.pool, fixture.sandbox_id, &read, disk).await?);
    assert!(!window_open(&db.pool, fixture.sandbox_id, &read).await?);
    assert!(fixture.read(&db.pool).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn window_stays_open_while_only_eligibility_changed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let read = fixture.read(&db.pool).await?.expect("eligible");
    insert_node(&db.pool, fixture.target_node_id, "worker-target").await?;

    assert_eq!(fixture.read(&db.pool).await?, None);
    assert!(window_open(&db.pool, fixture.sandbox_id, &read).await?);
    Ok(())
}
