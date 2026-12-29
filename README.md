
<p align="center"><img src="logo-brand.png" alt="drawing" width="250"/></p>

<p align="center" style="margin-bottom: 0px">Slings from a data source to a data target.</p>
<p align="center">See <a href="https://docs.slingdata.io/">docs.slingdata.io</a> for more details.</p>


<p align="center">
  <a href="https://github.com/slingdata-io/sling-cli/blob/master/LICENSE">
    <img alt="GitHub" src="https://img.shields.io/github/license/slingdata-io/sling-cli"/>
  </a>
  <a href="https://goreportcard.com/report/github.com/slingdata-io/sling-cli">
    <img src="https://goreportcard.com/badge/github.com/slingdata-io/sling-cli" />
  </a>
  <a href="https://pkg.go.dev/github.com/slingdata-io/sling-cli">
    <img src="https://pkg.go.dev/badge/github.com/slingdata-io/sling-cli.svg" alt="Go Reference"/>
  </a>
  <a href="https://discord.gg/q5xtaSNDvp">
    <img alt="Discord" src="https://img.shields.io/discord/1210406123744796702?style=flat&logo=discord&label=discord"/>
  </a>
  <a href="https://github.com/slingdata-io/sling-cli/tags" rel="nofollow">
    <img alt="GitHub tag (latest SemVer pre-release)" src="https://img.shields.io/github/v/tag/slingdata-io/sling-cli?include_prereleases&label=version"/>
  </a>
  <a href="https://pypi.org/project/sling/" rel="nofollow">
    <img alt="Pip Downloads" src="https://img.shields.io/pepy/dt/sling"/>
  </a>
  <a href="https://pypi.org/project/sling/" rel="nofollow">
    <img alt="Pip Downloads" src="https://img.shields.io/docker/pulls/slingdata/sling"/>
  </a>
</p>

Sling is a free command-line tool that moves data with the Extract & Load (EL) approach. You define each pipeline in a YAML or JSON file. It focuses on data movement between:

* Database to Database
* File System to Database
* Database to File System
* API to Database
* API to File System

## Install

```bash
curl -fsSL https://slingdata.io/install.sh | bash   # Mac / Linux
brew install slingdata-io/sling/sling               # Homebrew
docker pull slingdata/sling                         # Docker
pip install sling                                   # Python
```

```powershell
irm https://slingdata.io/install.ps1 | iex          # Windows
```

On Linux, the binary needs glibc 2.30 or later (arm64: 2.34). On RHEL 8, Alpine and other older or musl systems, use the Docker image.

For other options, see the [installation](https://docs.slingdata.io/sling-cli/getting-started) page.


https://github.com/slingdata-io/sling-cli/assets/7671010/e10ee716-1de8-4d53-8eb2-95c6d9d7f9f0

Some key features:
- Single Binary deployment (built with Go).
- Use Custom SQL as a stream: `--src-stream='select * from my_table where col1 > 10'`
- Manage / View / Test / Discover your connections with the [`sling conns`](https://docs.slingdata.io/sling-cli/environment#managing-connections) sub-command
- Use Environment Variable as connections if you prefer (`export MY_PG='postgres://...'`)
- Provide YAML or JSON configurations (perfect for git version control).
- Powerful [Replication](https://docs.slingdata.io/sling-cli/run/configuration/replication) logic, to replication many tables with a wildcard (`my_schema.*`).
- Reads your existing [DBT connections](https://docs.slingdata.io/sling-cli/environment#dbt-profiles-dbt-profiles.yml)
- Use your environment variable in your YAML / JSON config (`select * from my_table where date = '{date}'`)
- Convenient [Transformations](https://docs.slingdata.io/sling-cli/run/configuration/transformations), such as the `flatten` option, which auto-creates columns from your nested fields.
- Run Pre & Post SQL commands.
- many more!

---

Example [Replication](https://docs.slingdata.io/sling-cli/run/configuration/replication):

<p align="center"><img src="https://github.com/slingdata-io/sling-cli/assets/7671010/fcbd2c90-7d6c-4a03-9934-ba1fbeaad838" alt="replication.yaml" width="700"></p>

---

Available Connectors:
- **Databases**: [`adbc`](https://docs.slingdata.io/connections/database-connections/adbc) [`azuredwh`](https://docs.slingdata.io/connections/database-connections/azuredwh) [`azuresql`](https://docs.slingdata.io/connections/database-connections/azuresql) [`azuretable`](https://docs.slingdata.io/connections/database-connections/azuretable) [`bigquery`](https://docs.slingdata.io/connections/database-connections/bigquery) [`bigtable`](https://docs.slingdata.io/connections/database-connections/bigtable) [`clickhouse`](https://docs.slingdata.io/connections/database-connections/clickhouse) [`d1`](https://docs.slingdata.io/connections/database-connections/d1) [`databricks`](https://docs.slingdata.io/connections/database-connections/databricks) [`dbase`](https://docs.slingdata.io/connections/database-connections/dbase) [`duckdb`](https://docs.slingdata.io/connections/database-connections/duckdb) [`dynamodb`](https://docs.slingdata.io/connections/database-connections/dynamodb) [`elasticsearch`](https://docs.slingdata.io/connections/database-connections/elasticsearch) [`opensearch`](https://docs.slingdata.io/connections/database-connections/opensearch) [`exasol`](https://docs.slingdata.io/connections/database-connections/exasol) [`fabric`](https://docs.slingdata.io/connections/database-connections/fabric) [`firebolt`](https://docs.slingdata.io/connections/database-connections/firebolt) [`hana`](https://docs.slingdata.io/connections/database-connections/hana) [`mariadb`](https://docs.slingdata.io/connections/database-connections/mariadb) [`mongodb`](https://docs.slingdata.io/connections/database-connections/mongodb) [`motherduck`](https://docs.slingdata.io/connections/database-connections/motherduck) [`mysql`](https://docs.slingdata.io/connections/database-connections/mysql) [`odbc`](https://docs.slingdata.io/connections/database-connections/odbc) [`oracle`](https://docs.slingdata.io/connections/database-connections/oracle) [`postgres`](https://docs.slingdata.io/connections/database-connections/postgres) [`prometheus`](https://docs.slingdata.io/connections/database-connections/prometheus) [`proton`](https://docs.slingdata.io/connections/database-connections/proton) [`redshift`](https://docs.slingdata.io/connections/database-connections/redshift) [`scylladb`](https://docs.slingdata.io/connections/database-connections/scylladb) [`snowflake`](https://docs.slingdata.io/connections/database-connections/snowflake) [`sqlite`](https://docs.slingdata.io/connections/database-connections/sqlite) [`sqlserver`](https://docs.slingdata.io/connections/database-connections/sqlserver) [`starrocks`](https://docs.slingdata.io/connections/database-connections/starrocks) [`trino`](https://docs.slingdata.io/connections/database-connections/trino)

- **Data Lakes**:[`athena`](https://docs.slingdata.io/connections/datalake-connections/athena) [`Ducklake`](https://docs.slingdata.io/connections/datalake-connections/ducklake) [`iceberg`](https://docs.slingdata.io/connections/datalake-connections/iceberg) [`S3 Tables`](https://docs.slingdata.io/connections/datalake-connections/iceberg) [`lancedb`](https://docs.slingdata.io/connections/datalake-connections/lancedb)

- **File Systems**: [`azure`](https://docs.slingdata.io/connections/file-connections/azure) [`b2`](https://docs.slingdata.io/connections/file-connections/b2) [`dospaces`](https://docs.slingdata.io/connections/file-connections/dospaces) [`gs`](https://docs.slingdata.io/connections/file-connections/gs) [`local`](https://docs.slingdata.io/connections/file-connections/local) [`minio`](https://docs.slingdata.io/connections/file-connections/minio) [`r2`](https://docs.slingdata.io/connections/file-connections/r2) [`s3`](https://docs.slingdata.io/connections/file-connections/s3) [`sftp`](https://docs.slingdata.io/connections/file-connections/sftp) [`wasabi`](https://docs.slingdata.io/connections/file-connections/wasabi)
- **File Formats**: `csv`, `parquet`, `xlsx`, `json`, `geojson`, `avro`, `xml`, `sas7bdat`
- **APIs**: 125 official API specs, for example Stripe, HubSpot, Salesforce and Shopify. You can also write your own [API spec](https://docs.slingdata.io/concepts/api-specs). The API engine and your own specs are free. Official specs need CLI Pro or a paid Platform plan.

## CLI Pro and Platform

[CLI Pro](https://docs.slingdata.io/sling-cli/cli-pro) adds parallel streams, pipelines and hooks, state-based incremental loads, delete capture and official API specs. CLI Pro Max adds change data capture (CDC) and schema migration.

To start a free 10-day trial, run `sling auth login`. You do not need a credit card.

[Sling Platform](https://slingdata.io/platform) adds a web UI, schedules and agents that run in your infrastructure.

## AI agents

Run `sling mcp` to start the [MCP server](https://docs.slingdata.io/sling-cli/mcp) for your AI assistant.

Here are some additional links:
- https://slingdata.io
- https://docs.slingdata.io
- https://blog.slingdata.io

---

Ever wanted to quickly pipe in a CSV or JSON file into your database? Use sling to do so:

```bash
cat my_file.csv | sling run --tgt-conn MYDB --tgt-object my_schema.my_table
```

Or want to copy data between two databases? Do it with sling:
```bash
sling run --src-conn PG_DB --src-stream public.transactions \
  --tgt-conn MYSQL_DB --tgt-object mysql.bank_transactions \
  --mode full-refresh
```

Sling can also easily manage our local connections with the `sling conns` command:

```bash
$ sling conns set MY_PG url='postgresql://postgres:myPassword@pghost:5432/postgres'

$ sling conns list
+--------------------------+-----------------+-------------------+
| CONN NAME                | CONN TYPE       | SOURCE            |
+--------------------------+-----------------+-------------------+
| AWS_S3                   | FileSys - S3    | sling env yaml    |
| FINANCE_BQ               | DB - BigQuery   | sling env yaml    |
| DO_SPACES                | FileSys - S3    | sling env yaml    |
| LOCALHOST_DEV            | DB - PostgreSQL | dbt profiles yaml |
| MSSQL                    | DB - SQLServer  | sling env yaml    |
| MYSQL                    | DB - MySQL      | sling env yaml    |
| ORACLE_DB                | DB - Oracle     | env variable      |
| MY_PG                    | DB - PostgreSQL | sling env yaml    |
+--------------------------+-----------------+-------------------+

$ sling conns discover LOCALHOST_DEV
9:05AM INF Found 344 streams:
 - "public"."accounts"
 - "public"."bills"
 - "public"."connections"
 ...
```

---

Databricks: Unity Catalog Volumes are a file connection (`type: databricks-volume`). Direct Delta ingest uses `copy_method: zerobus` on `type: databricks`. See https://docs.slingdata.io/connections/database-connections/databricks

---

### S3-compatible endpoint addressing

For custom S3 endpoints that require virtual-hosted-style requests, such as
Alibaba Cloud OSS, set `url_style: vhost` in the connection:

```yaml
connections:
  OSS:
    type: s3
    bucket: example-bucket
    endpoint: https://oss-cn-hangzhou.aliyuncs.com
    region: cn-hangzhou
    url_style: vhost
    access_key_id: <access-key-id>
    secret_access_key: <secret-access-key>
```

Use the regional endpoint without the bucket name. Requests will address
`example-bucket.oss-cn-hangzhou.aliyuncs.com`. Omitting `url_style` preserves
existing custom-endpoint behavior.

## Installation

#### One-liner on Mac / Linux

```shell
curl -fsSL https://slingdata.io/install.sh | bash

# You're good to go!
sling -h
```

#### One-liner on Windows (PowerShell)

```powershell
irm https://slingdata.io/install.ps1 | iex

# You're good to go!
sling -h
```

#### Brew on Mac

```shell
brew install slingdata-io/sling/sling
```

#### Scoop on Windows

```powershell
scoop bucket add sling https://github.com/slingdata-io/scoop-sling.git
scoop install sling
```

#### Manual binary download

Pre-built binaries for macOS, Linux, and Windows are available on the [releases page](https://github.com/slingdata-io/sling-cli/releases).

### Compiling From Source

Requirements:
- Install Go 1.26+ (https://go.dev/doc/install)
- Install a C compiler ([gcc](https://www.google.com/search?q=install+gcc&oq=install+gcc), [tdm-gcc](https://jmeubank.github.io/tdm-gcc/), [mingw](https://www.google.com/search?q=install+mingw), etc)
- `CGO_ENABLED=1` (needed for SQLite and Databricks Zerobus; this repo's build scripts already set it)

#### Linux or Mac
```bash
git clone https://github.com/slingdata-io/sling-cli.git
cd sling-cli
bash scripts/build.sh

./sling --help
```

#### Windows (PowerShell)
```bash
git clone https://github.com/slingdata-io/sling-cli.git
cd sling-cli

.\scripts\build.ps1

.\sling --help
```

### Installing via Python Wrapper

`pip install sling`

Then you should be able to run `sling --help` from command line. 

Repository link: https://github.com/slingdata-io/sling-python

### Automated Dev Builds

Here are the links of the official development builds, which are the latest builds of the upcoming release.

- **Linux (x64)**: https://f.slingdata.io/dev/latest/sling_linux_amd64.tar.gz
- **Mac (arm64)**: https://f.slingdata.io/dev/latest/sling_darwin_arm64.tar.gz
- **Windows (x64)**: https://f.slingdata.io/dev/latest/sling_windows_amd64.tar.gz

If you're using the python wrapper, decompress the downloaded binary and put the path in the environment variable `SLING_BINARY` before running your python program.

## Contributing

We welcome contributions to improve Sling! Here are some guidelines to help you get started.

### Testing Guidelines

Sling has three main test suites: Database, File and CLI. When contributing, please ensure that your changes pass the relevant tests.

#### Running Tests

To run the full test suite, run below. However you'd need to define all the needed connections as shown [here](https://github.com/slingdata-io/sling-cli/blob/main/cmd/sling/sling_test.go#L52-L83), so it's recommended to target specific tests instead.

```sh
./scripts/build.sh
./scripts/test.sh
```

#### Targeting Specific Tests

You can target specific tests or suites using environment variables:

1. Database Suite:
   ```sh
   cd cmd/sling
   go test -v -run TestSuiteDatabasePostgres             # run all Postgres tests
   go test -v -run TestSuiteDatabasePostgres -- 1-3 # run Postgres tests 1, 2, 3
   ```

2. File Suite:
   ```sh
   cd cmd/sling
   go test -v -run TestSuiteFileS3               # run all S3 tests
   go test -v -run TestSuiteFileS3 -- 1,2,3 # run S3 tests 1, 2, 3
   ```

3. CLI Suite:
   ```sh
   cd cmd/sling
   export SLING_BIN=./sling
   go test -v -run TestCLI             # run all CLI tests
   go test -v -run TestCLI -- 31+ # run CLI tests 31 and all subsequent tests
   go test -v -run TestCLI -- build.1-5,validate # run cases of nested suites
   ```

   The nested suites (`- suite: <file>` in `tests/suite.cli.yaml`) have their own IDs. Select their cases as `<key>.<id>`. The key comes from the file name: `suite.cli.build.yaml` gives `build`. A bare number selects a case of the root suite only.

You can specify individual test numbers, ranges, or use the '+' suffix to run all tests from a certain number:

- `go test -v -run TestCLI -- "1,2,3"`: Run tests 1, 2, and 3
- `go test -v -run TestSuiteFileS3 -- "1-5"`: Run tests 1 through 5
- `go test -v -run TestCLI -- "3+"`: Run test 3 and all subsequent tests

#### Test Suites Overview

1. **Database Suite**: Tests database-related functionality.
   - Located in: `cmd/sling/sling_test.go`
   - Configuration: `tests/suite.db.template.tsv`

2. **File Suite**: Tests file system operations.
   - Located in: `cmd/sling/sling_test.go`
   - Configuration: `tests/suite.file.template.tsv`

3. **CLI Suite**: Tests command-line interface functionality.
   - Located in: `cmd/sling/sling_cli_test.go`
   - Configuration: `tests/suite.cli.yaml`

### Adding New Tests

When introducing new features or addressing bugs, it's essential to incorporate relevant tests, focusing mainly on the CLI suite file located at `cmd/sling/suite.cli.yaml`. The database and file suites serve as templates applicable across all connectors, making them more sensitive to modifications. Therefore, any changes to these suites will be managed internally.

 When adding new test entries in the CLI suite file, feel free to create a new replication file in folder `tests/replications`, or a corresponding source file in the `tests/files` directory. Also include the expected output or the number of expected rows/streams in the new test entry.

### Pull Request Process

1. Ensure your code adheres to the existing style and passes all tests.
2. Update the README.md with details of changes to the interface, if applicable.
3. Create a Pull Request with a clear title and description.

Thank you for contributing to sling-cli!
