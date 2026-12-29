# Copyright (c) Erickson Lopez. MIT License.
<#
.SYNOPSIS
    Runs Stryker.NET mutation testing locally across all or selected ecosystem packages.
.DESCRIPTION
    Executes Stryker with package-specific configuration files and designated output directories.
.PARAMETER Package
    Target package to mutate (default: "All"). Accepts any package key or "All".
.PARAMETER MutationLevel
    Mutation level to run (Basic, Standard, Advanced). Default is Standard.
#>

[CmdletBinding()]
param (
    [string]$Package = "All",
    [ValidateSet("Basic", "Standard", "Advanced")]
    [string]$MutationLevel = "Standard"
)

$ErrorActionPreference = "Stop"

$packages = [ordered]@{
    "Core"               = @{ config = "stryker-config.json"; output = "StrykerOutput/core"; testDir = "tests/EricksonLopez.Outbox.Tests" }
    "OutboxAbstractions" = @{ config = "stryker-outboxabstractions-config.json"; output = "StrykerOutput/outboxabstractions"; testDir = "tests/EricksonLopez.Outbox.Tests" }
    "OpenTelemetry"      = @{ config = "stryker-opentelemetry-config.json"; output = "StrykerOutput/opentelemetry"; testDir = "tests/EricksonLopez.Outbox.Tests" }
    "Testing"            = @{ config = "stryker-testing-config.json"; output = "StrykerOutput/testing"; testDir = "tests/EricksonLopez.Outbox.Testing.Tests" }
    "Inbox"              = @{ config = "stryker-inbox-config.json"; output = "StrykerOutput/inbox"; testDir = "tests/EricksonLopez.Inbox.Tests" }
    "InboxAbstractions"  = @{ config = "stryker-inboxabstractions-config.json"; output = "StrykerOutput/inboxabstractions"; testDir = "tests/EricksonLopez.Inbox.Tests" }
    "InboxAspNetCore"    = @{ config = "stryker-inboxaspnetcore-config.json"; output = "StrykerOutput/inboxaspnetcore"; testDir = "tests/EricksonLopez.Inbox.AspNetCore.Tests" }
    "InboxEfCore"        = @{ config = "stryker-inboxefcore-config.json"; output = "StrykerOutput/inboxefcore"; testDir = "tests/EricksonLopez.Inbox.EntityFrameworkCore.Tests" }
    "InboxEvents"        = @{ config = "stryker-inboxevents-config.json"; output = "StrykerOutput/inboxevents"; testDir = "tests/EricksonLopez.Inbox.Events.Tests" }
    "InboxMariaDb"       = @{ config = "stryker-inboxmariadb-config.json"; output = "StrykerOutput/inboxmariadb"; testDir = "tests/EricksonLopez.Inbox.MariaDb.Tests" }
    "InboxMySql"         = @{ config = "stryker-inboxmysql-config.json"; output = "StrykerOutput/inboxmysql"; testDir = "tests/EricksonLopez.Inbox.MySql.Tests" }
    "InboxOracle"        = @{ config = "stryker-inboxoracle-config.json"; output = "StrykerOutput/inboxoracle"; testDir = "tests/EricksonLopez.Inbox.Oracle.Tests" }
    "InboxPostgreSql"    = @{ config = "stryker-inboxpostgresql-config.json"; output = "StrykerOutput/inboxpostgresql"; testDir = "tests/EricksonLopez.Inbox.PostgreSql.Tests" }
    "InboxSqlite"        = @{ config = "stryker-inboxsqlite-config.json"; output = "StrykerOutput/inboxsqlite"; testDir = "tests/EricksonLopez.Inbox.Sqlite.Tests" }
    "InboxSqlServer"     = @{ config = "stryker-inboxsqlserver-config.json"; output = "StrykerOutput/inboxsqlserver"; testDir = "tests/EricksonLopez.Inbox.SqlServer.Tests" }
    "Analyzers"          = @{ config = "stryker-analyzers-config.json"; output = "StrykerOutput/analyzers"; testDir = "tests/EricksonLopez.Outbox.Analyzers.Tests" }
    "SourceGenerators"   = @{ config = "stryker-sourcegenerators-config.json"; output = "StrykerOutput/sourcegenerators"; testDir = "tests/EricksonLopez.Outbox.SourceGenerators.Tests" }
    "Aspire"             = @{ config = "stryker-aspire-config.json"; output = "StrykerOutput/aspire"; testDir = "tests/EricksonLopez.Outbox.Aspire.Tests" }
    "Brighter"           = @{ config = "stryker-brighter-config.json"; output = "StrykerOutput/brighter"; testDir = "tests/EricksonLopez.Outbox.Brighter.Tests" }
    "AwsSqs"             = @{ config = "stryker-awssqs-config.json"; output = "StrykerOutput/awssqs"; testDir = "tests/EricksonLopez.Outbox.Brokers.AwsSqs.Tests" }
    "AzureEventHubs"     = @{ config = "stryker-azureeventhubs-config.json"; output = "StrykerOutput/azureeventhubs"; testDir = "tests/EricksonLopez.Outbox.Brokers.AzureEventHubs.Tests" }
    "AzureServiceBus"    = @{ config = "stryker-azureservicebus-config.json"; output = "StrykerOutput/azureservicebus"; testDir = "tests/EricksonLopez.Outbox.Brokers.AzureServiceBus.Tests" }
    "GooglePubSub"       = @{ config = "stryker-googlepubsub-config.json"; output = "StrykerOutput/googlepubsub"; testDir = "tests/EricksonLopez.Outbox.Brokers.GooglePubSub.Tests" }
    "Kafka"              = @{ config = "stryker-kafka-config.json"; output = "StrykerOutput/kafka"; testDir = "tests/EricksonLopez.Outbox.Brokers.Kafka.Tests" }
    "Nats"               = @{ config = "stryker-nats-config.json"; output = "StrykerOutput/nats"; testDir = "tests/EricksonLopez.Outbox.Brokers.Nats.Tests" }
    "RabbitMQ"           = @{ config = "stryker-rabbitmq-config.json"; output = "StrykerOutput/rabbitmq"; testDir = "tests/EricksonLopez.Outbox.Brokers.RabbitMQ.Tests" }
    "RedisStreams"       = @{ config = "stryker-redisstreams-config.json"; output = "StrykerOutput/redisstreams"; testDir = "tests/EricksonLopez.Outbox.Brokers.RedisStreams.Tests" }
    "Dapr"               = @{ config = "stryker-dapr-config.json"; output = "StrykerOutput/dapr"; testDir = "tests/EricksonLopez.Outbox.Dapr.Tests" }
    "EntityFrameworkCore"= @{ config = "stryker-efcore-config.json"; output = "StrykerOutput/efcore"; testDir = "tests/EricksonLopez.Outbox.EntityFrameworkCore.Tests" }
    "Events"             = @{ config = "stryker-events-config.json"; output = "StrykerOutput/events"; testDir = "tests/EricksonLopez.Outbox.Events.Tests" }
    "MassTransit"        = @{ config = "stryker-masstransit-config.json"; output = "StrykerOutput/masstransit"; testDir = "tests/EricksonLopez.Outbox.MassTransit.Tests" }
    "Mediator"           = @{ config = "stryker-mediator-config.json"; output = "StrykerOutput/mediator"; testDir = "tests/EricksonLopez.Outbox.Mediator.Tests" }
    "MediatR"            = @{ config = "stryker-mediatr-config.json"; output = "StrykerOutput/mediatr"; testDir = "tests/EricksonLopez.Outbox.MediatR.Tests" }
    "NServiceBus"        = @{ config = "stryker-nservicebus-config.json"; output = "StrykerOutput/nservicebus"; testDir = "tests/EricksonLopez.Outbox.NServiceBus.Tests" }
    "Rebus"              = @{ config = "stryker-rebus-config.json"; output = "StrykerOutput/rebus"; testDir = "tests/EricksonLopez.Outbox.Rebus.Tests" }
    "MessagePack"        = @{ config = "stryker-messagepack-config.json"; output = "StrykerOutput/messagepack"; testDir = "tests/EricksonLopez.Outbox.Serialization.MessagePack.Tests" }
    "Protobuf"           = @{ config = "stryker-protobuf-config.json"; output = "StrykerOutput/protobuf"; testDir = "tests/EricksonLopez.Outbox.Serialization.Protobuf.Tests" }
    "MariaDb"            = @{ config = "stryker-mariadb-config.json"; output = "StrykerOutput/mariadb"; testDir = "tests/EricksonLopez.Outbox.Storage.MariaDb.Tests" }
    "MongoDb"            = @{ config = "stryker-mongodb-config.json"; output = "StrykerOutput/mongodb"; testDir = "tests/EricksonLopez.Outbox.Storage.MongoDb.Tests" }
    "MySql"              = @{ config = "stryker-mysql-config.json"; output = "StrykerOutput/mysql"; testDir = "tests/EricksonLopez.Outbox.Storage.MySql.Tests" }
    "Oracle"             = @{ config = "stryker-oracle-config.json"; output = "StrykerOutput/oracle"; testDir = "tests/EricksonLopez.Outbox.Storage.Oracle.Tests" }
    "PostgreSql"         = @{ config = "stryker-postgresql-config.json"; output = "StrykerOutput/postgresql"; testDir = "tests/EricksonLopez.Outbox.Storage.PostgreSql.Tests" }
    "Sqlite"             = @{ config = "stryker-sqlite-config.json"; output = "StrykerOutput/sqlite"; testDir = "tests/EricksonLopez.Outbox.Storage.Sqlite.Tests" }
    "SqlServer"          = @{ config = "stryker-sqlserver-config.json"; output = "StrykerOutput/sqlserver"; testDir = "tests/EricksonLopez.Outbox.Storage.SqlServer.Tests" }
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repoRoot

$targets = @()
if ($Package -eq "All") {
    $targets = $packages.Keys
} elseif ($packages.Contains($Package)) {
    $targets = @($Package)
} else {
    Write-Error "Unknown package '$Package'. Available options: $($packages.Keys -join ', '), All"
    exit 1
}

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "  STRYKER.NET LOCAL MUTATION TESTING RUNNER       " -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Target Packages: $($targets -join ', ')"
Write-Host "Mutation Level : $MutationLevel`n"

dotnet tool restore 2>$null
$useLocalTool = ($LASTEXITCODE -eq 0)

$prevStrykerRun = $env:STRYKER_MUTATION_RUN
$env:STRYKER_MUTATION_RUN = "true"
$failed = $false

try {
    foreach ($t in $targets) {
        $entry = $packages[$t]
        $configPath = Join-Path $repoRoot $entry.config
        $outputDir = Join-Path $repoRoot $entry.output
        $testDir = Join-Path $repoRoot $entry.testDir

        if (-not (Test-Path $configPath)) {
            Write-Warning "Configuration file '$($entry.config)' not found. Skipping $t."
            continue
        }

        Write-Host "Running Stryker for $t ($($entry.config))..." -ForegroundColor Yellow
        Push-Location $testDir
        try {
            if ($useLocalTool) {
                dotnet tool run dotnet-stryker --config-file $configPath --mutation-level $MutationLevel --concurrency 2 --output $outputDir
            } else {
                dotnet stryker --config-file $configPath --mutation-level $MutationLevel --concurrency 2 --output $outputDir
            }
            $strykerExit = $LASTEXITCODE
        } finally {
            Pop-Location
        }
        if ($strykerExit -ne 0) {
            Write-Host "[FAIL] Stryker failed or fell below break threshold for $t" -ForegroundColor Red
            $failed = $true
        } else {
            Write-Host "[OK] $t passed Stryker mutation testing." -ForegroundColor Green
        }
    }
} finally {
    if ($null -eq $prevStrykerRun) {
        Remove-Item Env:STRYKER_MUTATION_RUN -ErrorAction SilentlyContinue
    } else {
        $env:STRYKER_MUTATION_RUN = $prevStrykerRun
    }
}

if ($failed) {
    Write-Host "`nOne or more packages failed the mutation quality gate." -ForegroundColor Red
    exit 1
}

Write-Host "`nAll tested packages passed the Stryker mutation quality gate!" -ForegroundColor Green
exit 0
