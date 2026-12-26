# Sling Test justfile
# Run `just` or `just help` to see available recipes

set shell := ["bash", "-lc"]

# Run base tests
test-base: test-cli test-connections test-dbio test-core test-python
    #!/usr/bin/env bash
    set -e
    echo "✓ All base tests passed!"

# Run all tests
test-all: test-cli test-connections test-dbio test-core test-python test-cdc test-eval
    #!/usr/bin/env bash
    set -e
    echo "✓ All tests passed!"

# Build the sling binary
build:
    #!/usr/bin/env bash
    set -e
    echo "Building sling binary..."
    (cd cmd/sling && rm -f sling && go build .)
    echo "✓ Build complete"

# Test CLI
test-cli arg1="": build
    #!/usr/bin/env bash
    set -e
    echo "TESTING CLI {{arg1}}"
    export SLING_BINARY="$PWD/cmd/sling/sling"
    export RUN_ALL=true
    bash scripts/test.cli.sh "{{arg1}}"

# Test replication defaults
test-replication-defaults:
    #!/usr/bin/env bash
    set -e
    echo "TESTING replication defaults"
    (cd cmd/sling && go test -v -run 'TestReplicationDefaults')

# Test file connections
test-connections-file arg1="TestSuiteFile" arg2="" arg3="":
    #!/usr/bin/env bash
    set -e
    echo "TESTING file connections {{arg1}} {{arg2}}"
    (cd cmd/sling && go test -v -parallel 3 -run "{{arg1}}" -- "{{arg2}}" "{{arg3}}")

# Test database connections
test-connections-database arg1="TestSuiteDatabase" arg2="" arg3="":
    #!/usr/bin/env bash
    set -e
    echo "TESTING database connections {{arg1}} {{arg2}}"
    (cd cmd/sling && RUN_ALL=TRUE go test -v -parallel 4 -timeout 35m -run "{{arg1}}" -- "{{arg2}}" "{{arg3}}")

# Test core (sling core functionality)
test-core:
    #!/usr/bin/env bash
    set -e
    echo "TESTING core sling functionality"
    (cd core/sling && go test -v -run 'TestTransformMsUUID')
    (cd core/sling && go test -v -run 'TestReplication|TestPipelineLoad')
    (cd core/sling && go test -v -run 'TestColumnCasing')
    (cd core/sling && go test -run 'TestCheck')
    (cd core/sling && go test -v -run 'TestArrowLane|TestCompactText|TestCreateTableIfNotExists|TestCreateSchemaIfNotExists|TestProcessWildcardsSchemaless|TestDatasetToCompact|TestErrorHelper|TestInfinityHint|TestExpandSelectColumns|TestGetFormatMapAPISourceStreamTable|TestFormatTargetObjectNameSchemaless|TestFormatMapKeepsConfig|TestFormatMapConcurrentStreamID|TestMarkdownLines|TestPrepareLegacySQLHooks|TestStateSetConcurrentTasks|TestStateSetConcurrentStatusWrites|TestStateSetAllocs|TestStateSetExecutionError|TestStateSetRendersStore|TestRuntimeStateKeepsTaskFields|TestTaskStatusSnapshot|TestTaskDfConcurrentAccess|TestIsFullRefreshCDC|TestValidateFileTargetLimits|TestValidateIncrementalFileTarget|TestCheckIncrementalFileUpdateKey|TestUnmarshalTaskEnv|TestContinuous|TestCDCGroupRunnerSnapshotStreams|TestCDCSnapshotResume|TestCDCGroupRunnerSnapshotIsolation|TestPrepareFinalKeepsNewTable|TestCDCStreamUnitCopy|TestCDCGroupRunnerKillHook|TestCDCGroupRunnerTaskContexts|TestCDCWriteContextCancel|TestCDCStateCommitFails|TestCDCGroupRunnerTruncate|TestCDCCycleCaughtUp|TestCDCTruncateSQL|TestTaskSetDfKeepsDataflow|TestReadFromDBMissingUpdateKey|TestPythonRequirement|TestPythonSettings|TestPythonPolicy|TestDuckDirectLoad|TestCDCWriteCached|TestCDCWarmTarget|TestNeedsRowLevelDML|TestLakeMaintenance|TestLakeMaintainer')
    (cd core/sling && go test -race -run 'TestFormatMapKeepsConfig|TestFormatMapConcurrentStreamID|TestTaskDfConcurrentAccess|TestStateSetConcurrentTasks|TestStateSetConcurrentStatusWrites|TestTaskStatusSnapshot|TestRuntimeStateConcurrentAccess|TestContinuousLeaseDuckDbState')
    (cd core/store && go test -v -run 'TestSyncReplicationExecStatus|TestStoreSetReplicationExecKeepsConfigEnv|TestStatusHidesEnvRefValues|TestMachineID')
    (cd core/env && go test -v)
    (cd cmd/sling && go test -run 'TestAuth|TestProPrompter|TestPrompter|TestCheckUpdateCache|TestNestedRunTimeout|TestReplicationRunAfterTimeout|TestReplicationDocExamples')
    (cd core/secrets && go test -v)
    (cd core/sling/assist && go test -v)
    (cd core/sling/project && go test -v)
    (cd core/sling/validate && go test -v)
    (cd core/sling/build && go test -v)

# Test all connections (file + database)
test-connections: test-replication-defaults test-connections-file test-connections-database

# Test dbio connection
test-dbio-connection:
    #!/usr/bin/env bash
    set -e
    echo "TESTING dbio connection"
    (cd core/dbio/connection && go test -v -run 'TestConnection|TestDynamoDBConnectionURL|TestLanceDBConnectionURL|TestDuckDbConnectionQuackURL|TestSQLServerNamedInstance|TestEnvVarRefRenders|TestPromoteLiteralSecrets|TestRejectLiteralSecretsNested|TestSetValidated|TestEnvFileConnsSetKeepsFile|TestSecretRef|TestRejectLiteralSecretsAcceptsRefs|TestRejectLiteralSecretsSkipsMask|TestParseConnsInput|TestGetLocalConnsIcebergSQLCatalog|TestResolveIcebergSQLCatalog|TestReadDbtConnections|TestInjectOAuthSecrets')

# Test dbio iop (input/output processing)
test-dbio-iop:
    echo "TESTING dbio iop"
    infisical-load dev /dbio && cd core/dbio/iop && go test -timeout 5m -v -run 'TestParseDate|TestDetectDelimiter|TestFIX|TestConstraints|TestDuckDb|TestDuckMapLiteral|TestEnsureBinDuckDB|TestParquetDuckDb|TestIcebergReader|TestDeltaReader|TestPartition|TestExtractPartitionTimeValue|TestGetLowestPartTimeUnit|TestMatchedPartitionMask|TestGeneratePartURIsFromRange|TestDataset|TestValidateNames|TestExcelDateToTime|TestExcelNumFmtKind|TestExcelUseStoredNumbers|TestExcelNumberFormats|TestNewExcelDataset|TestNormalizeNumberText|TestStreamProcessorCastThousands|TestBinaryToHex|TestBinaryToDecimal|TestArrow|TestFunctions|TestQueue|TestEvaluator|TestTransforms|TestColumnTyping|TestNativeTypeToGeneral|TestRecordStream|TestDatastream|TestConsumeArrowRecords|TestParquetArrowWriter|TestUnwrap|TestApplySelect|TestSelector|TestFlattenRecord|TestJSON|TestXML|TestGoogleSheetWriteSheet|TestExtractSecondPartitionTimeValue|TestBatchClosesWhenLimitIsBelowCount|TestStreamProcessorCastFractionToInt|TestStreamProcessorCastBinaryLikeJson|TestCoerceUnsizedDecimalCast|TestDecomposedToRat|TestDecodeJSONIfBase64|TestEncodeRowAsJSONObject|TestCSVSkipLines|TestCsvCarriageReturn|TestCsvLineFeedWithQuotedCarriageReturn|TestScanCarrRet|TestDetectCarrRet|TestAvroScanEnd|TestReaderReadyRetriesFailedOpenAndClose|TestPause|TestParseModifiers|TestTokenizeModifiers|TestCollectInlineIndexes|TestMakeIndexName|TestGenerateCopyStatementEpochPartitionKey|TestGenerateCopyStatementPartitionSkipsFileSize|TestRenderStringMethodCallHint|TestOpenTunnelProxy_(ForwardsTraffic|UnreachableProxy)|TestSSHHostKey|TestSSHOptions|TestUntarGz|TestCommitChecksum|TestDataflowStats|TestFormatValue|TestColumnsGeneratedMatches' && go test -race -count=1 -run 'TestDatastreamBytesInline|TestBWColumnTypeChange|TestCommitChecksumKeepsColumnStats|TestDatastreamLimitedConcurrentPush|TestPauseWhileStreamCloses|TestDatastreamStats|TestDataflowStats|TestStreamProcessorInfinityCount|TestDatastreamMergeDataflow|TestArrowReaderChunkedRows' . && cd -

# Test dbio database
test-dbio-database:
    #!/usr/bin/env bash
    set -e
    echo "TESTING dbio database"
    (cd core/dbio/database && go test -v -run 'TestParseTableName|TestRegexMatch|TestParseColumnName|TestParseSQLMultiStatements|TestTableStatementKind|TestStatementRunner|TestBaseConnExecMulti|TestBaseConnPinSession|TestBaseConnStreamRowsContextIterator|TestQueryContextCancelsChildren|TestTrimSQLComments|TestAddPrimaryKeyToDDL|TestTableFinalizeAggregateFields|TestTableSelectCastColumns|TestAdbcLaneRead|TestArrowDBConn|TestMySQLArrow|TestArrowLane|TestDbase|TestDynamoDB|TestLanceDBConn|TestDuckDbConn|TestDuckLakeConn|TestIceberg|TestZerobus|TestAlignZerobusSource|TestColumnsToZerobusArrowSchema|TestCopyViaZerobus|TestIsZerobusSchemaLag|TestMapZerobusIPCCompression|TestSerializeRecordToIPC|TestVolumeDeleteRetryOn429|TestRedshift(EnsureAWSCredentials|GetS3Props|MakeCopyCredentialString|RedactCredentials)|TestCleanRedactsSessionToken|TestSoftMergeGuardIsNullSafe|TestChangeCaptureTemplatesRankBeforeFilter|TestClickhouseMergeTemplatesCastPK|TestHana|TestGetSchemataAll|TestIndexDDL|TestParseIndexes|TestTableKeys|TestStarRocks(SchemaMigration|ForeignKeys)DDL|TestStarRocksInsertBatchStreamBatchLimit|TestOracleInsertBatchStreamLimit|TestSQLiteBulkImportStreamKeepsAllBatches|TestBulkImportFlowUnreadRows|TestPromChunkReader|TestStarRocksNewTransactionFailSafe|TestStarRocksStreamLoadTimeout|TestD1StreamRowsPaged|TestSnowflakeStage|TestWriteCsvWithoutQuotesTimestampz|TestOpenPgx|TestPgTimeInRange|TestPgCopy|TestPgParallelScan|TestTableSelectLimitOffset|TestTableSelectOffsetAllDialects|TestSelectFirebirdLimit|TestTableDropUnsupportedSchema|TestFilterTablesEmptySchema|TestSQLColumnsODBCTextAsNumeric|TestFirebirdSelectLimit|TestFirebirdIncrementalSelectLimit|TestODBCTemplateTypeDetect|TestAthena(MergeTemplates|EnsureQuotes|CastTimestamp|TableFormat|GenerateDDL)|TestLakeMaintenance')
    (cd core/dbio/database && go test -run TestChunkByColumnRange)
    (cd core/dbio/database && go test -race -run 'TestBaseConnStreamRowsContextIterator')

# Test dbio filesys
test-dbio-filesys:
    echo "TESTING dbio filesys"
    infisical-load dev /dbio && cd core/dbio/filesys && go test -v -run 'TestFileSysLocalCsv|TestFileSysLocalJson|TestFileSysLocalParquet|TestFileSysLocalFormat|TestFileSysGoogle|TestFileSysGoogleDrive|TestFileSysS3|TestFileSysAzure|TestFileSysSftp|TestFileSysFtp|TestExcel|TestFileSysLocalIceberg|TestFileSysLocalDelta' && cd -

# Test dbio filesys without cloud credentials
test-dbio-filesys-local:
    #!/usr/bin/env bash
    set -e
    echo "TESTING dbio filesys (local)"
    (cd core/dbio/filesys && go test -v -run 'TestArrowFileSet|TestArrowLane|TestDatabricksVolume|TestMergeReaders|TestExcelRangeFormats|TestFileSysGoogleADC|TestSftpProxy')

# Test dbio types
test-dbio-types:
    #!/usr/bin/env bash
    set -e
    echo "TESTING dbio types"
    (cd core/dbio && go test -v .)

# Test dbio api
test-dbio-api:
    #!/usr/bin/env bash
    set -e
    echo "TESTING dbio api"
    (cd core/dbio/api && go test -v)

# Test all dbio
test-dbio: test-dbio-types test-dbio-connection test-dbio-iop test-dbio-database test-dbio-filesys-local test-dbio-api # test-dbio-filesys

# Test Python (default, without ARROW)
test-python-main:
    #!/usr/bin/env bash
    set -e
    echo "TESTING Python"
    export SLING_BINARY="$PWD/cmd/sling/sling"
    (cd ../sling-python/sling && uv sync --group test && uv run python -m pytest tests/tests.py -v)
    (cd ../sling-python/sling && uv run python -m pytest tests/test_api_spec.py -v)

# Test Python class without ARROW
test-python-arrow-false:
    #!/usr/bin/env bash
    set -e
    echo "TESTING Python class (ARROW=false)"
    export SLING_BINARY="$PWD/cmd/sling/sling"
    (cd ../sling-python/sling && uv sync --group test && SLING_USE_ARROW=false uv run python -m pytest tests/test_sling_class.py -v)

# Test Python class with ARROW
test-python-arrow-true:
    #!/usr/bin/env bash
    set -e
    echo "TESTING Python class (ARROW=true)"
    export SLING_BINARY="$PWD/cmd/sling/sling"
    (cd ../sling-python/sling && uv sync --group test && SLING_USE_ARROW=true uv run python -m pytest tests/test_sling_class.py -v)

# Test Python Connection class (sling conns exec/test, arrow IPC, CSV streaming, limit)
test-python-conns:
    #!/usr/bin/env bash
    set -e
    echo "TESTING Python Connection class"
    export SLING_BINARY="$PWD/cmd/sling/sling"
    (cd ../sling-python/sling && uv sync --group test && uv run python -m pytest tests/test_connection.py -v)

# Run all Python tests
test-python: test-python-main test-python-arrow-false test-python-arrow-true test-python-conns

test-cdc-basic:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh basic)

test-cdc-continuous-network-drop:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh continuous_network_drop)

test-cdc-continuous-restart:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh continuous_server_restart)

# 72h soak, a release check. Set CDC_SOAK_HOURS for a shorter run.
test-cdc-soak:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh continuous_soak)

test-cdc-soft-delete:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh soft_delete)

test-cdc-soft-replay:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh replay)

test-cdc-soft-sustained:
    #!/usr/bin/env bash
    set -e
    (cd ../sling && bash scripts/test.cdc.sh sustained)

# Run all CDC test
test-cdc: test-cdc-basic test-cdc-soft-delete test-cdc-soft-replay

# Eval assist smoke (claude, smoke tags, 1 trial)
test-eval-smoke: build
    #!/usr/bin/env bash
    set -e
    echo "EVAL assist smoke (claude, 1 trial)"
    export SLING_BIN="$PWD/cmd/sling/sling"
    go test -v -count=1 ./tests/evals -run TestEvalAssist -- \
      --arms claude --tags smoke --trials 1 --max-suite-usd 15

# Eval assist full (claude+grok, 3 trials). Optional baseline: just eval-assist-full path.jsonl
test-eval-full baseline="": build
    #!/usr/bin/env bash
    set -e
    echo "EVAL assist full (claude+grok, 3 trials)"
    export SLING_BIN="$PWD/cmd/sling/sling"
    EXTRA=""
    if [ -n "{{baseline}}" ]; then
      EXTRA="--baseline {{baseline}}"
    fi
    go test -v -count=1 ./tests/evals -run TestEvalAssist -- \
      --arms claude,grok --trials 3 --max-suite-usd 15 $EXTRA

test-eval: test-eval-full

test-dbio-core-python: test-dbio test-core test-python
    #!/usr/bin/env bash
    set -e
    echo "✓ All tests passed!"

# Test ADBC DuckDB via Docker (auto-detects host arch, skips cross-arch)
# Usage: just test-adbc-docker [amd64|arm64|amd64,arm64]
test-adbc-docker arch="amd64,arm64":
    #!/usr/bin/env bash
    set -e
    echo "TESTING ADBC DuckDB via Docker ({{arch}})"
    bash tests/pipelines/adbc/duckdb/run_docker_test.sh "{{arch}}"

# Clean build artifacts
clean:
    #!/usr/bin/env bash
    echo "Cleaning build artifacts..."
    rm -f cmd/sling/sling
    cd ../sling-python/sling && find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true && cd -
    cd core/dbio && rm -f .test 2>/dev/null || true && cd -
    echo "✓ Clean complete"

