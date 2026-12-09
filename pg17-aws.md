# PG17_AWS

# Release Guideline: AWS RDS PostgreSQL 13 → 17.11 (In-place)

## Configuration

```
DB_ID=database-1-instance-1
REGION=ap-northeast-1
TARGET_VERSION=17.11
```

## Step 1. Check current DB configuration

**Command:**

```
aws rds describe-db-instances \
  --db-instance-identifier "$DB_ID" \
  --region "$REGION" \
  --query 'DBInstances[0].{
    Status:DBInstanceStatus,
    EngineVersion:EngineVersion,
    InstanceClass:DBInstanceClass,
    MultiAZ:MultiAZ,
    BackupRetention:BackupRetentionPeriod,
    ParameterGroups:DBParameterGroups,
    ReadReplicas:ReadReplicaDBInstanceIdentifiers
  }' \
  --output json
```

**Expected:**

- DB status = `available`.

- Engine = PostgreSQL 13.x.

- Record current DB instance class, parameter group and read replicas.

- Backup retention &gt; 0.

Stop if the DB is not available or has pending modifications that could interfere with the upgrade.

## Step 2. Validate upgrade target

**Command:**

```
SOURCE_VERSION=$(aws rds describe-db-instances \
  --db-instance-identifier "$DB_ID" \
  --region "$REGION" \
  --query 'DBInstances[0].EngineVersion' \
  --output text)

aws rds describe-db-engine-versions \
  --engine postgres \
  --engine-version "$SOURCE_VERSION" \
  --region "$REGION" \
  --query "DBEngineVersions[0].ValidUpgradeTarget[?EngineVersion=='${TARGET_VERSION}'].EngineVersion" \
  --output text
```

**Expected:**

```
17.11
```

Stop if the result is empty. Do not proceed unless PostgreSQL 17.11 is a valid upgrade target for the current source version and Region.

## Step 3. Prepare PostgreSQL 17 parameter group

Check the current parameter group.

If using a custom PG13 parameter group, create a compatible PG17 parameter group.

**Command:**

```
aws rds create-db-parameter-group \
  --db-parameter-group-name postgres17-custom \
  --db-parameter-group-family postgres17 \
  --description "PostgreSQL 17 production parameter group" \
  --region "$REGION"
```

Copy required custom parameter values from the PG13 parameter group. Do not blindly copy all parameters.

**Expected:**

- Parameter group family = `postgres17`.

- Required custom parameters are configured.

- No incompatible or deprecated parameters.

Use `default.postgres17` instead if the current configuration uses the default parameter group.

## Step 4. Run SQL prechecks

Execute the following queries before the maintenance window.

**4.1. Prepared transactions**

```
SELECT COUNT(*) FROM pg_catalog.pg_prepared_xacts;
```

Expected: `0`.

**4.2. Invalid databases**

```
SELECT datname
FROM pg_database
WHERE datconnlimit = -2;
```

Expected: No rows.

**4.3. Logical replication slots**

```
SELECT slot_name, plugin, database, active
FROM pg_replication_slots
WHERE slot_type = 'logical';
```

Expected: No rows.

If slots exist, identify their consumers and coordinate their removal. Do not delete slots that are still required by CDC/DMS.

**4.4. Unsupported data types**

```
SELECT COUNT(*)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_attribute a ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
WHERE NOT a.attisdropped
  AND a.atttypid IN (
    'pg_catalog.regproc'::regtype,
    'pg_catalog.regprocedure'::regtype,
    'pg_catalog.regoper'::regtype,
    'pg_catalog.regoperator'::regtype,
    'pg_catalog.regconfig'::regtype,
    'pg_catalog.regdictionary'::regtype
  )
  AND n.nspname NOT IN ('pg_catalog', 'information_schema');
```

Expected: `0`.

Also check `sql_identifier` and `aclitem` using the full AWS pre-upgrade queries.

**4.5. Large Objects**

```
SELECT COUNT(*) FROM pg_largeobject_metadata;
```

Expected: Record the result. If there are 25–30 million objects, ensure sufficient memory (AWS recommends at least 32 GB).

**4.6. Extensions**

```
SELECT extname, extversion
FROM pg_extension
ORDER BY extname;
```

Expected:

- All extensions are compatible with PostgreSQL 17.

- No unsupported extensions.

- If using RDKit version 4.6.0 or lower, direct upgrade to PG17 is not supported. A prerequisite upgrade is required.

Run database-specific checks on every database.

## Step 5. Create a manual snapshot

**Command:**

```
SNAPSHOT_ID="${DB_ID}-before-pg17-$(date +%Y%m%d)"

aws rds create-db-snapshot \
  --db-instance-identifier "$DB_ID" \
  --db-snapshot-identifier "$SNAPSHOT_ID" \
  --region "$REGION"

aws rds wait db-snapshot-available \
  --db-snapshot-identifier "$SNAPSHOT_ID" \
  --region "$REGION"
```

**Expected:**

```
Snapshot status: available
```

Do not proceed until the snapshot is available.

## Step 6. Execute In-place Major Version Upgrade

Before execution:

- Confirm maintenance window.

- Stop application deployments and database migrations.

- Pause batch jobs that write to the database.

- Notify application owners about downtime.

- Confirm snapshot availability.

- Confirm the PG17 parameter group is ready.

**Command:**

```
aws rds modify-db-instance \
  --db-instance-identifier "$DB_ID" \
  --engine-version "$TARGET_VERSION" \
  --db-parameter-group-name postgres17-custom \
  --allow-major-version-upgrade \
  --apply-immediately \
  --region "$REGION"
```

Replace `postgres17-custom` with `default.postgres17` if using the default parameter group.

**Expected:**

- AWS accepts the modification.

- DB status changes to `upgrading`.

- PostgreSQL engine version changes to `17.11`.

The database will be unavailable during the upgrade.

## Step 7. Monitor upgrade progress

**Command:**

```
aws rds describe-db-instances \
  --db-instance-identifier "$DB_ID" \
  --region "$REGION" \
  --query 'DBInstances[0].{
    Status:DBInstanceStatus,
    EngineVersion:EngineVersion
  }' \
  --output json
```

Wait until:

```
DBInstanceStatus = available
EngineVersion = 17.11
```

Check RDS Events and PostgreSQL logs, especially:

- `pg_upgrade_precheck.log`

- `pg_upgrade_internal.log`

- `pg_upgrade_server.log`

If precheck fails, resolve all issues in `pg_upgrade_precheck.log` before retrying.

## Step 8. Post-upgrade validation

**8.1. Verify PostgreSQL version**

```
SELECT version();
SHOW server_version;
```

Expected: PostgreSQL 17.11.

**8.2. Upgrade extensions**

Check installed extensions and upgrade supported extensions where required:

```
ALTER EXTENSION extension_name UPDATE;
```

Execute in each database where the extension is installed.

**8.3. Refresh optimizer statistics**

```
ANALYZE VERBOSE;
```

Execute on every database.

**8.4. Application validation**

Verify:

- Application connectivity.

- Read/write operations.

- Critical API endpoints.

- Connection pools.

- Read replica status.

- Query execution plans and performance.

- CloudWatch metrics and PostgreSQL logs.

**Expected:**

- Application works normally.

- No critical database errors.

- Query performance meets the baseline.

- All required replicas are healthy.

Release application traffic after validation succeeds.

## Step 9. Rollback procedure

Important: RDS does not support direct downgrade from PG17 to PG13.

If rollback is required, restore the pre-upgrade snapshot into a new DB instance.

```
aws rds restore-db-instance-from-db-snapshot \
  --db-instance-identifier "${DB_ID}-rollback" \
  --db-snapshot-identifier "$SNAPSHOT_ID" \
  --db-instance-class <ORIGINAL_INSTANCE_CLASS> \
  --region "$REGION"
```

After restore:

1. Wait until the new instance is available.

2. Verify PostgreSQL version and data.

3. Restore required security and parameter configurations.

4. Update application DB endpoint.

5. Validate application connectivity.

Note: Writes committed after the original snapshot are not automatically included in the restored database. Coordinate the write freeze and data recovery strategy before cutover.
