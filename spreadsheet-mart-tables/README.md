# Spreadsheet Mart Tables (Reverse ETL)

<!-- TOC -->

- [Spreadsheet Mart Tables (Reverse ETL)](#spreadsheet-mart-tables-reverse-etl)
  - [Workflow](#workflow)
    - [Input Contract](#input-contract)
    - [Load and Swap](#load-and-swap)
    - [Trigger](#trigger)
    - [Limitations](#limitations)
  - [Resources](#resources)
  - [Deployment](#deployment)
    - [Network and Login](#network-and-login)
  - [Mart DDL](#mart-ddl)
  - [Glue Job Run](#glue-job-run)
  - [Destroy](#destroy)

<!-- TOC -->

Copies the OrcaVault data marts into Aurora PostgreSQL `orcanexus-<stage>`, database
`orcanexus`, schema `mart`, the backend of the OrcaNexus Data API. It is a plain copy: mart
transformations belong upstream, in the OrcaVault dbt project.

## Workflow

```text
OrcaVault daily run, 03:00 Melbourne time
  ├─ Redshift UNLOAD of each mart table to S3
  └─ OrcaVaultRunFinished event
       └─ rule → Glue workflow → this job
            └─ each table: load a shadow copy in mart_stg, check it, swap it into mart
```

The OrcaVault run does the UNLOAD, see
[The unload](https://github.com/umccr/orcahouse/tree/main/infra/orcavault-run#the-unload). The
job writes a run summary to
`s3://<lz-bucket>/orcaglue/spreadsheet__mart_tables/<stage>/orcanexus_mart_tables.manifest.json`,
with each table's status, rows before and after, the unload's `LastModified`, and a failed
table's SQLSTATE. Its `unlisted_tables` are manifests the job didn't load, such as a new mart
missing from the [DDL file](#mart-ddl).

### Input Contract

Each mart table's UNLOAD, as gzipped CSV with a header row and a manifest, under
`s3://orcavault-<stage>-warehouse-115253169271-ap-southeast-2-an/v1/csv/mart/<table>/`:

```sql
UNLOAD ('SELECT * FROM mart.lims')
TO 's3://orcavault-dev-warehouse-115253169271-ap-southeast-2-an/v1/csv/mart/lims/lims_'
IAM_ROLE default
FORMAT AS CSV
HEADER
GZIP
MANIFEST
ALLOWOVERWRITE;
```

- **Header.** Every part needs one: each is imported with `HEADER MATCH`. Empty parts are
  skipped.
- **NULL.** Without `NULL AS '\N'`, NULL unloads as an empty field, so empty strings load as
  NULL. To keep them apart, unload with it and run the job with `--null_marker '\N'`.
- **Bucket.** The parts must be in that bucket, the only one the Aurora `s3Import` role
  (`orcanexus-<stage>-rds-s3-import-role`) can read.

### Load and Swap

The job first waits up to 3 minutes for Aurora to accept a login, which resumes it from 0 ACU.
Then, for each table, it sets `Content-Encoding: gzip` on the parts, which the Aurora `aws_s3`
import needs and UNLOAD doesn't set, and in one transaction:

1. Creates the shadow table `mart_stg.<table>` from [job/mart_tables.json](job/mart_tables.json).
2. Imports each part with `aws_s3.table_import_from_s3` and `HEADER MATCH`, which fails if the
   CSV's columns differ from the file's. For about 2 minutes after Aurora resumes, an import
   fails with `XX000 unable to access credentials`, so the job retries it from a savepoint every
   10 s for up to 5 minutes.
3. Checks the row count equals the rows imported, and refuses to empty a non-empty table unless
   run with `--allow_empty true`.
4. Builds the indexes, runs `ANALYZE`, and grants `SELECT` to `mart-readers`.
5. Swaps: `DROP TABLE mart.<table>`, `ALTER TABLE mart_stg.<table> SET SCHEMA mart`, `COMMIT`.

Readers see the old table until the commit and the new one after it, never a partial or empty
one. The drop waits for queries on the table, and new queries queue behind it. After 5 s
(`lock_timeout`) the job rolls back to before the swap, waits 10 s and retries, up to 6 times,
without reloading.

Any error rolls the table back, so it keeps its rows. Every table is attempted, and the job
fails at the end if any failed, which raises the Glue failure alert in Slack through the
[orcahouse notification stack](https://github.com/umccr/orcahouse/tree/main/infra/notification).

### Trigger

The rule `orcaglue-<stage>-spreadsheet-mart-tables-start` matches the
[run event](https://github.com/umccr/orcahouse/tree/main/infra/orcavault-run#the-run-event) of
each OrcaVault run of its stage that unloaded the mart. EventBridge can't start a Glue job, so
the rule starts the workflow `orcaglue-<stage>-spreadsheet-mart-tables-workflow`, whose `EVENT`
trigger runs the job.

```json
{
  "source": ["orcahouse.orcavault"],
  "detail-type": ["OrcaVaultRunFinished"],
  "detail": {
    "environment": ["<stage>"],
    "outcome": ["succeeded", "warned"],
    "unloadOutcome": ["succeeded"]
  }
}
```

- **One run at a time.** A manual run during a triggered one fails with
  `ConcurrentRunsExceededException`. An event that arrives during a run starts none and
  [isn't retried](https://docs.aws.amazon.com/glue/latest/dg/workflows_overview.html), so start
  the job by hand after it.
- **`trigger-enabled`** switches the rule. The Glue trigger stays `CREATED` either way. To check
  or stop the rule, see [The mart's event rule](../README_DEPLOY.md#the-marts-event-rule).
- **A new stack deploys with `trigger-enabled` `false` first.** Its first `pulumi up` creates
  the rule before the rule's target, and EventBridge drops an event that matches a rule with no
  target.

### Limitations

- **No views or foreign keys on the mart tables.** The swap can't drop a table that others
  depend on, so that table fails with `2BP01`.
- **A long query blocks the swap.** A transaction held open past the retries, such as an idle
  one in `psql`, fails the table with `55P03`.
- **The job owns the grants.** The swap drops the old table's grants, so don't grant by hand:
  add the role to `mart-readers`.
- **Tables swap one by one**, so during a run some are a refresh ahead of others.
- **A column change reaches the API at the swap**, so change the OrcaNexus jOOQ model with it. A
  query prepared before the swap can fail once with `cached plan must not change result type`.
- **A statement has 10 minutes** (`statement_timeout`). If an import nears it, unload with
  `MAXFILESIZE` for smaller parts.

## Resources

The stack:

| Resource | Purpose |
|---|---|
| Glue job `orcaglue-<stage>-spreadsheet-mart-tables-job` | The load |
| Inline policy `orcaglue-<stage>-spreadsheet-mart-tables-policy` on the shared Glue role | The job's S3 and Aurora access, below |
| Security group `orcaglue-<stage>-spreadsheet-mart-tables-sg`, Glue connection `orcaglue-<stage>-spreadsheet-mart-tables-vpc` | Run the job in the Aurora VPC. See [Network and Login](#network-and-login) |
| Workflow `orcaglue-<stage>-spreadsheet-mart-tables-workflow`, its trigger, rule `orcaglue-<stage>-spreadsheet-mart-tables-start` and its role | Start the job. See [Trigger](#trigger) |
| The job script, wheels, RDS CA bundle and DDL file | Uploaded to the landing zone |

| Statement | Grants |
|---|---|
| `MartSourceS3List` | `s3:ListBucket` on the source bucket, under `source-prefix` |
| `MartSourceS3Objects` | `s3:GetObject` and `s3:PutObject` under `source-prefix`, to read the manifests and set `Content-Encoding` on the parts |
| `AuroraIamAuth` | `rds-db:connect` as `dbuser_rw` only |

Outside the stack:

- **`dbuser_rw` and the `mart` and `mart_stg` schemas**, from the orcahouse DBA script
  `infra/aurora/dba/04_rw.sql`. `shared-infra` needs no change.
- **The `mart` tables**, which the job creates, so `dbuser_rw` owns them. Only it can drop or
  alter them, and `sadmin` can only read them. To change one by hand, log in as `dbuser_rw` with
  an IAM auth token. A table the job didn't create fails with `42501 must be owner of table`, or
  `42809` for a foreign table: drop it as `sadmin`, then start the job, which creates it.

## Deployment

Follow [README_DEPLOY.md](../README_DEPLOY.md). Unlike the TSA modules, it loads Aurora, not
Redshift:

- Once per stage, before the first deploy, run `04_rw.sql` against Aurora as `sadmin`, and check
  that `glue-subnet` is in the Aurora writer's AZ.
- Before each `pulumi preview` or `pulumi up`, run `make wheels` here. The stack uploads the
  wheels, and fails without them.
- Deploy a new stack with `trigger-enabled` `false` first. See [Trigger](#trigger).

Module-specific config, in [Pulumi.dev.yaml](Pulumi.dev.yaml):

| Key | Dev value | Purpose |
|---|---|---|
| `requirements` | `job/requirements.txt` | The job's pinned wheels, which `make wheels` downloads |
| `rds-ca-bundle` | `job/rds-ca-ap-southeast-2-bundle.pem` | Verifies Aurora's certificate |
| `mart-ddl` | `job/mart_tables.json` | The tables' DDL. See [Mart DDL](#mart-ddl) |
| `source-bucket` | `orcavault-dev-warehouse-115253169271-ap-southeast-2-an` | The UNLOAD bucket |
| `source-prefix` | `v1/csv/mart/` | One folder per table |
| `aurora-cluster` | `orcanexus-dev` | The stack looks up its endpoint, port, resource ID and security group |
| `aurora-database` | `orcanexus` | |
| `aurora-user` | `dbuser_rw` | Created by `04_rw.sql` |
| `glue-subnet` | `UomPrimaryPrivateSubnetA` | The `Name` tag of a private subnet in the Aurora writer's AZ. Prod: `UomPrimaryPrivateSubnetC` |
| `mart-tables` | Not set | Optional. A subset of the DDL file's tables. Without it, the job loads them all |
| `mart-readers` | `dbuser_ro` | Granted `SELECT` on each new table |
| `trigger-enabled` | `"true"` | Turns on the [Trigger](#trigger)'s rule |

### Network and Login

- **Network.** The Glue connection runs the job in a private subnet of the university VPC
  `UomPrimaryVpc`, the private cluster's VPC. Its security group allows all TCP between the
  job's workers, which Glue requires, 443 out to the AWS APIs, and 5432 out to the Aurora
  security group, which already allows the VPC.
- **Login.** Each session logs in as `dbuser_rw` with an IAM auth token, which the job signs
  with the Glue role's credentials, so there is no password.
- **TLS.** The job checks Aurora's certificate and host name, as `sslmode=verify-full` does,
  against [job/rds-ca-ap-southeast-2-bundle.pem](job/rds-ca-ap-southeast-2-bundle.pem). When AWS
  adds a CA, refresh it with `make ca-bundle`.
- **Driver.** Glue 5.0 has no PostgreSQL driver. [job/requirements.txt](job/requirements.txt)
  pins pg8000 and all its dependencies, with hashes, and Glue installs them from the uploaded
  wheels with `--no-index`, so a run never reaches PyPI.

## Mart DDL

[job/mart_tables.json](job/mart_tables.json) holds each table's columns, with the Redshift
types and order, and its indexes. The job creates the shadow tables from it, so a change
reaches Aurora at the first run after `pulumi up`.

- **Columns** are generated from Redshift dev, so don't edit them. After a mart changes,
  regenerate them from this directory, then change the OrcaNexus jOOQ model to match:

  ```bash
  export AWS_PROFILE=unimelb-warehouse-prod-admin
  make ddl
  git diff job/mart_tables.json
  ```

- **Tables** are the ones in the file. To add or drop one, name them all:
  `make ddl mart_tables=bam,fastq,…`.
- **Indexes** are edited by hand, and `make ddl` keeps them. Each is named
  `<table>_<columns>_idx`. Add them for the OrcaNexus API's filters and sort orders.

Both stacks load every table in the file. On 2026-11-05, the prod Redshift `mart` had the same
10 tables and columns as dev's. `accreditation_lims` and `external_lims` were added on
2026-12-09, from umccr/orcavault#56. To hold a table back from a stage, list the others in its
`mart-tables`. If prod's columns ever differ, `HEADER MATCH` fails that table, and it keeps its
rows.

## Glue Job Run

See [README_GLUE_JOB.md](../README_GLUE_JOB.md).

```bash
aws glue start-job-run --job-name orcaglue-dev-spreadsheet-mart-tables-job

# A dry run sets Content-Encoding on the parts and writes the summary, without Aurora.
aws glue start-job-run --job-name orcaglue-dev-spreadsheet-mart-tables-job \
  --arguments '{"--dry_run":"true"}'

# Some tables only.
aws glue start-job-run --job-name orcaglue-dev-spreadsheet-mart-tables-job \
  --arguments '{"--mart_tables":"lims,fastq"}'

# Runs started by the trigger.
aws glue get-workflow-runs --name orcaglue-dev-spreadsheet-mart-tables-workflow --max-results 5
```

To check Aurora, query it with the RDS Query Editor as `sadmin`, or with `psql` through the
OrcaNexus bastion tunnel as `dbuser_ro`.

Locally, only a dry run works, because only Glue reaches the private cluster. See
[Run a Module](../README_LOCAL.md#run-a-module), then `make run-dry` in the container. Unit
tests: `make test`.

## Destroy

See [Teardown](../README_DEPLOY.md#teardown). The Aurora tables, the `mart_stg` schema and the
`dbuser_rw` login aren't part of the stack. To retire the module, drop the tables as
`dbuser_rw`, then the login and the schema as `sadmin`.
