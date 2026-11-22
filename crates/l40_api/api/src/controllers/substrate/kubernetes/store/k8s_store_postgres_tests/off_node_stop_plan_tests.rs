//! Postgres behaviors for the restore-source plan of a `stopped` sandbox
//! whose disk artifact the control plane wrote after its node was gone.

use super::*;

/// **Only a disk the off-node stop wrote reads as off-node, whatever the
/// nodes say.** The off-node stop leaves exactly this row: `stopped`,
/// unplaced, pinned to a `disk` `stop` artifact whose snapshot row carries
/// `written_off_node`. Its executions fallback still names the gone node, so
/// without the flag a start would pin its pod there. A node-written disk of
/// the same shape keeps the ordinary plan, and a node mapped to that name
/// can't clear the flag, however its `created_at` sorts against the stop.
#[tokio::test]
async fn only_a_disk_written_off_node_reads_as_off_node() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "stopped").await?;
    let disk = LocalArtifactId::new();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(disk)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         VALUES ($1, 1, $2, 'space', 'ip-10-0-0-52.ec2.internal', 'retired', FALSE)"
    ))
    .bind(sandbox_id)
    .bind(K8sStore::execution_pod_name(sandbox_id, 1))
    .execute(&fixture.pool)
    .await?;
    let snapshot_id = SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, org_id, local_artifact_id,
              artifact_kind, artifact_origin)
         VALUES ($1, $2, 'disk', 'ready', '00000000-0000-0000-0000-000000000001',
                 $3, 'disk', 'stop')"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(disk)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, 's3://test-bucket/disk?region=us-east-1',
                 '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(snapshot_id)
    .execute(&fixture.pool)
    .await?;

    // A node wrote this disk: same shape, ordinary plan, even with its node
    // gone.
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(!plan.stopped_disk_off_node);

    sqlx::query(sql!(
        "UPDATE snapshots SET written_off_node = TRUE WHERE id = $1"
    ))
    .bind(snapshot_id)
    .execute(&fixture.pool)
    .await?;
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(plan.stopped_disk_off_node);
    assert_eq!(
        plan.node_name.as_deref(),
        Some("ip-10-0-0-52.ec2.internal"),
        "the fallback names the gone node, which is why the flag is checked first"
    );

    // A replacement under the gone node's name, targeted by the row, whose
    // `created_at` sorts before the stop: what a registration that began
    // before the stop and committed after it leaves, or what a later
    // lifecycle transition's restamp makes of any node registered since.
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.52'::inet, 'worker', 'k8s', 'registered')"
    ))
    .bind(node_id)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, 'ip-10-0-0-52.ec2.internal')"
    ))
    .bind(node_id)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE nodes n
            SET created_at = s.lifecycle_changed_at - INTERVAL '1 hour'
           FROM sandboxes s
          WHERE n.id = $1 AND s.id = $2"
    ))
    .bind(node_id)
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(&fixture.pool)
    .await?;
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        plan.stopped_disk_off_node,
        "no node mapped to the name can hold a disk the control plane wrote"
    );
    Ok(())
}
