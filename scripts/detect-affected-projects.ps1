# Copyright (c) Erickson Lopez. MIT License.
<#
.SYNOPSIS
    Detects which packages are affected by a Git diff (e.g. Pull Request vs main).
.DESCRIPTION
    Analyzes changed files between a base commit and head commit.
    Categorizes changes to determine:
    1. Whether production C# code or tests were modified (skipping Stryker if docs-only).
    2. Which specific package(s) were modified, building a targeted matrix for Stryker.
.PARAMETER BaseRef
    Base git reference (default: "origin/main").
.PARAMETER HeadRef
    Head git reference (default: "HEAD").
.PARAMETER RunAll
    Forces inclusion of all packages regardless of git diff (useful for main push, schedule, or manual release).
#>

[CmdletBinding()]
param (
    [string]$BaseRef = "origin/main",
    [string]$HeadRef = "HEAD",
    [switch]$RunAll,
    [string]$RunAllMode = "false"
)

$ErrorActionPreference = "Stop"

$shouldRunAll = $RunAll.IsPresent -or ($RunAllMode -eq "true" -or $RunAllMode -eq "True" -or $RunAllMode -eq "1" -or $RunAllMode -eq "all")

$packageMap = [ordered]@{
    "Core" = @{
        patterns = @("src/EricksonLopez.Outbox/", "tests/EricksonLopez.Outbox.Tests/")
        config = "stryker-config.json"
        outputDir = "StrykerOutput/core"
        artifact = "stryker-report-core"
    }
    "OutboxAbstractions" = @{
        patterns = @("src/EricksonLopez.Outbox.Abstractions/", "tests/EricksonLopez.Outbox.Tests/")
        config = "stryker-outboxabstractions-config.json"
        outputDir = "StrykerOutput/outboxabstractions"
        artifact = "stryker-report-outboxabstractions"
    }
    "OpenTelemetry" = @{
        patterns = @("src/EricksonLopez.Outbox.OpenTelemetry/", "tests/EricksonLopez.Outbox.Tests/")
        config = "stryker-opentelemetry-config.json"
        outputDir = "StrykerOutput/opentelemetry"
        artifact = "stryker-report-opentelemetry"
    }
    "Testing" = @{
        patterns = @("src/EricksonLopez.Outbox.Testing/", "tests/EricksonLopez.Outbox.Testing.Tests/")
        config = "stryker-testing-config.json"
        outputDir = "StrykerOutput/testing"
        artifact = "stryker-report-testing"
    }
    "Inbox" = @{
        patterns = @("src/EricksonLopez.Inbox/", "tests/EricksonLopez.Inbox.Tests/")
        config = "stryker-inbox-config.json"
        outputDir = "StrykerOutput/inbox"
        artifact = "stryker-report-inbox"
    }
    "InboxAbstractions" = @{
        patterns = @("src/EricksonLopez.Inbox.Abstractions/", "tests/EricksonLopez.Inbox.Tests/")
        config = "stryker-inboxabstractions-config.json"
        outputDir = "StrykerOutput/inboxabstractions"
        artifact = "stryker-report-inboxabstractions"
    }
    "InboxAspNetCore" = @{
        patterns = @("src/EricksonLopez.Inbox.AspNetCore/", "tests/EricksonLopez.Inbox.AspNetCore.Tests/")
        config = "stryker-inboxaspnetcore-config.json"
        outputDir = "StrykerOutput/inboxaspnetcore"
        artifact = "stryker-report-inboxaspnetcore"
    }
    "InboxEfCore" = @{
        patterns = @("src/EricksonLopez.Inbox.EntityFrameworkCore/", "tests/EricksonLopez.Inbox.EntityFrameworkCore.Tests/")
        config = "stryker-inboxefcore-config.json"
        outputDir = "StrykerOutput/inboxefcore"
        artifact = "stryker-report-inboxefcore"
    }
    "InboxEvents" = @{
        patterns = @("src/EricksonLopez.Inbox.Events/", "tests/EricksonLopez.Inbox.Events.Tests/")
        config = "stryker-inboxevents-config.json"
        outputDir = "StrykerOutput/inboxevents"
        artifact = "stryker-report-inboxevents"
    }
    "InboxMariaDb" = @{
        patterns = @("src/EricksonLopez.Inbox.MariaDb/", "tests/EricksonLopez.Inbox.MariaDb.Tests/")
        config = "stryker-inboxmariadb-config.json"
        outputDir = "StrykerOutput/inboxmariadb"
        artifact = "stryker-report-inboxmariadb"
    }
    "InboxMySql" = @{
        patterns = @("src/EricksonLopez.Inbox.MySql/", "tests/EricksonLopez.Inbox.MySql.Tests/")
        config = "stryker-inboxmysql-config.json"
        outputDir = "StrykerOutput/inboxmysql"
        artifact = "stryker-report-inboxmysql"
    }
    "InboxOracle" = @{
        patterns = @("src/EricksonLopez.Inbox.Oracle/", "tests/EricksonLopez.Inbox.Oracle.Tests/")
        config = "stryker-inboxoracle-config.json"
        outputDir = "StrykerOutput/inboxoracle"
        artifact = "stryker-report-inboxoracle"
    }
    "InboxPostgreSql" = @{
        patterns = @("src/EricksonLopez.Inbox.PostgreSql/", "tests/EricksonLopez.Inbox.PostgreSql.Tests/")
        config = "stryker-inboxpostgresql-config.json"
        outputDir = "StrykerOutput/inboxpostgresql"
        artifact = "stryker-report-inboxpostgresql"
    }
    "InboxSqlite" = @{
        patterns = @("src/EricksonLopez.Inbox.Sqlite/", "tests/EricksonLopez.Inbox.Sqlite.Tests/")
        config = "stryker-inboxsqlite-config.json"
        outputDir = "StrykerOutput/inboxsqlite"
        artifact = "stryker-report-inboxsqlite"
    }
    "InboxSqlServer" = @{
        patterns = @("src/EricksonLopez.Inbox.SqlServer/", "tests/EricksonLopez.Inbox.SqlServer.Tests/")
        config = "stryker-inboxsqlserver-config.json"
        outputDir = "StrykerOutput/inboxsqlserver"
        artifact = "stryker-report-inboxsqlserver"
    }
    "Analyzers" = @{
        patterns = @("src/EricksonLopez.Outbox.Analyzers/", "tests/EricksonLopez.Outbox.Analyzers.Tests/")
        config = "stryker-analyzers-config.json"
        outputDir = "StrykerOutput/analyzers"
        artifact = "stryker-report-analyzers"
    }
    "SourceGenerators" = @{
        patterns = @("src/EricksonLopez.Outbox.SourceGenerators/", "tests/EricksonLopez.Outbox.SourceGenerators.Tests/")
        config = "stryker-sourcegenerators-config.json"
        outputDir = "StrykerOutput/sourcegenerators"
        artifact = "stryker-report-sourcegenerators"
    }
    "Aspire" = @{
        patterns = @("src/EricksonLopez.Outbox.Aspire/", "tests/EricksonLopez.Outbox.Aspire.Tests/")
        config = "stryker-aspire-config.json"
        outputDir = "StrykerOutput/aspire"
        artifact = "stryker-report-aspire"
    }
    "Brighter" = @{
        patterns = @("src/EricksonLopez.Outbox.Brighter/", "tests/EricksonLopez.Outbox.Brighter.Tests/")
        config = "stryker-brighter-config.json"
        outputDir = "StrykerOutput/brighter"
        artifact = "stryker-report-brighter"
    }
    "AwsSqs" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.AwsSqs/", "tests/EricksonLopez.Outbox.Brokers.AwsSqs.Tests/")
        config = "stryker-awssqs-config.json"
        outputDir = "StrykerOutput/awssqs"
        artifact = "stryker-report-awssqs"
    }
    "AzureEventHubs" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.AzureEventHubs/", "tests/EricksonLopez.Outbox.Brokers.AzureEventHubs.Tests/")
        config = "stryker-azureeventhubs-config.json"
        outputDir = "StrykerOutput/azureeventhubs"
        artifact = "stryker-report-azureeventhubs"
    }
    "AzureServiceBus" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.AzureServiceBus/", "tests/EricksonLopez.Outbox.Brokers.AzureServiceBus.Tests/")
        config = "stryker-azureservicebus-config.json"
        outputDir = "StrykerOutput/azureservicebus"
        artifact = "stryker-report-azureservicebus"
    }
    "GooglePubSub" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.GooglePubSub/", "tests/EricksonLopez.Outbox.Brokers.GooglePubSub.Tests/")
        config = "stryker-googlepubsub-config.json"
        outputDir = "StrykerOutput/googlepubsub"
        artifact = "stryker-report-googlepubsub"
    }
    "Kafka" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.Kafka/", "tests/EricksonLopez.Outbox.Brokers.Kafka.Tests/")
        config = "stryker-kafka-config.json"
        outputDir = "StrykerOutput/kafka"
        artifact = "stryker-report-kafka"
    }
    "Nats" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.Nats/", "tests/EricksonLopez.Outbox.Brokers.Nats.Tests/")
        config = "stryker-nats-config.json"
        outputDir = "StrykerOutput/nats"
        artifact = "stryker-report-nats"
    }
    "RabbitMQ" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.RabbitMQ/", "tests/EricksonLopez.Outbox.Brokers.RabbitMQ.Tests/")
        config = "stryker-rabbitmq-config.json"
        outputDir = "StrykerOutput/rabbitmq"
        artifact = "stryker-report-rabbitmq"
    }
    "RedisStreams" = @{
        patterns = @("src/EricksonLopez.Outbox.Brokers.RedisStreams/", "tests/EricksonLopez.Outbox.Brokers.RedisStreams.Tests/")
        config = "stryker-redisstreams-config.json"
        outputDir = "StrykerOutput/redisstreams"
        artifact = "stryker-report-redisstreams"
    }
    "Dapr" = @{
        patterns = @("src/EricksonLopez.Outbox.Dapr/", "tests/EricksonLopez.Outbox.Dapr.Tests/")
        config = "stryker-dapr-config.json"
        outputDir = "StrykerOutput/dapr"
        artifact = "stryker-report-dapr"
    }
    "EntityFrameworkCore" = @{
        patterns = @("src/EricksonLopez.Outbox.EntityFrameworkCore/", "tests/EricksonLopez.Outbox.EntityFrameworkCore.Tests/")
        config = "stryker-efcore-config.json"
        outputDir = "StrykerOutput/efcore"
        artifact = "stryker-report-efcore"
    }
    "Events" = @{
        patterns = @("src/EricksonLopez.Outbox.Events/", "tests/EricksonLopez.Outbox.Events.Tests/")
        config = "stryker-events-config.json"
        outputDir = "StrykerOutput/events"
        artifact = "stryker-report-events"
    }
    "MassTransit" = @{
        patterns = @("src/EricksonLopez.Outbox.MassTransit/", "tests/EricksonLopez.Outbox.MassTransit.Tests/")
        config = "stryker-masstransit-config.json"
        outputDir = "StrykerOutput/masstransit"
        artifact = "stryker-report-masstransit"
    }
    "Mediator" = @{
        patterns = @("src/EricksonLopez.Outbox.Mediator/", "tests/EricksonLopez.Outbox.Mediator.Tests/")
        config = "stryker-mediator-config.json"
        outputDir = "StrykerOutput/mediator"
        artifact = "stryker-report-mediator"
    }
    "MediatR" = @{
        patterns = @("src/EricksonLopez.Outbox.MediatR/", "tests/EricksonLopez.Outbox.MediatR.Tests/")
        config = "stryker-mediatr-config.json"
        outputDir = "StrykerOutput/mediatr"
        artifact = "stryker-report-mediatr"
    }
    "NServiceBus" = @{
        patterns = @("src/EricksonLopez.Outbox.NServiceBus/", "tests/EricksonLopez.Outbox.NServiceBus.Tests/")
        config = "stryker-nservicebus-config.json"
        outputDir = "StrykerOutput/nservicebus"
        artifact = "stryker-report-nservicebus"
    }
    "Rebus" = @{
        patterns = @("src/EricksonLopez.Outbox.Rebus/", "tests/EricksonLopez.Outbox.Rebus.Tests/")
        config = "stryker-rebus-config.json"
        outputDir = "StrykerOutput/rebus"
        artifact = "stryker-report-rebus"
    }
    "MessagePack" = @{
        patterns = @("src/EricksonLopez.Outbox.Serialization.MessagePack/", "tests/EricksonLopez.Outbox.Serialization.MessagePack.Tests/")
        config = "stryker-messagepack-config.json"
        outputDir = "StrykerOutput/messagepack"
        artifact = "stryker-report-messagepack"
    }
    "Protobuf" = @{
        patterns = @("src/EricksonLopez.Outbox.Serialization.Protobuf/", "tests/EricksonLopez.Outbox.Serialization.Protobuf.Tests/")
        config = "stryker-protobuf-config.json"
        outputDir = "StrykerOutput/protobuf"
        artifact = "stryker-report-protobuf"
    }
    "MariaDb" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.MariaDb/", "tests/EricksonLopez.Outbox.Storage.MariaDb.Tests/")
        config = "stryker-mariadb-config.json"
        outputDir = "StrykerOutput/mariadb"
        artifact = "stryker-report-mariadb"
    }
    "MongoDb" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.MongoDb/", "tests/EricksonLopez.Outbox.Storage.MongoDb.Tests/")
        config = "stryker-mongodb-config.json"
        outputDir = "StrykerOutput/mongodb"
        artifact = "stryker-report-mongodb"
    }
    "MySql" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.MySql/", "tests/EricksonLopez.Outbox.Storage.MySql.Tests/")
        config = "stryker-mysql-config.json"
        outputDir = "StrykerOutput/mysql"
        artifact = "stryker-report-mysql"
    }
    "Oracle" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.Oracle/", "tests/EricksonLopez.Outbox.Storage.Oracle.Tests/")
        config = "stryker-oracle-config.json"
        outputDir = "StrykerOutput/oracle"
        artifact = "stryker-report-oracle"
    }
    "PostgreSql" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.PostgreSql/", "tests/EricksonLopez.Outbox.Storage.PostgreSql.Tests/")
        config = "stryker-postgresql-config.json"
        outputDir = "StrykerOutput/postgresql"
        artifact = "stryker-report-postgresql"
    }
    "Sqlite" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.Sqlite/", "tests/EricksonLopez.Outbox.Storage.Sqlite.Tests/")
        config = "stryker-sqlite-config.json"
        outputDir = "StrykerOutput/sqlite"
        artifact = "stryker-report-sqlite"
    }
    "SqlServer" = @{
        patterns = @("src/EricksonLopez.Outbox.Storage.SqlServer/", "tests/EricksonLopez.Outbox.Storage.SqlServer.Tests/")
        config = "stryker-sqlserver-config.json"
        outputDir = "StrykerOutput/sqlserver"
        artifact = "stryker-report-sqlserver"
    }
}

$globalTriggers = @("Directory.Build.props", "Directory.Packages.props", "EricksonLopez.Outbox.slnx", ".editorconfig")

$hasCodeChanges = $false
$allAffected = $false
$affectedPackages = [System.Collections.Generic.HashSet[string]]::new()

if ($shouldRunAll) {
    Write-Host "Forced RunAll mode enabled: running Stryker across all $($packageMap.Count) packages." -ForegroundColor Cyan
    $hasCodeChanges = $true
    $allAffected = $true
    foreach ($pkg in $packageMap.Keys) {
        [void]$affectedPackages.Add($pkg)
    }
} else {
    $changedFiles = @()
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"

    try {
        # Attempt 1: 3-dot diff between BaseRef and HeadRef (standard PR comparison)
        $rawOutput = git diff --name-only "$BaseRef...$HeadRef" 2>&1
        $changedFiles = @($rawOutput | Where-Object { $_ -is [string] -and $_ -notmatch '^(warning:|fatal:)' -and $_.Trim() -ne "" })

        if ($LASTEXITCODE -ne 0 -or $changedFiles.Count -eq 0) {
            # Attempt 2: 2-dot diff
            $rawOutput2 = git diff --name-only "$BaseRef" "$HeadRef" 2>&1
            $changedFiles = @($rawOutput2 | Where-Object { $_ -is [string] -and $_ -notmatch '^(warning:|fatal:)' -and $_.Trim() -ne "" })
        }
    } catch {
        $changedFiles = @()
    }

    if ($changedFiles.Count -eq 0) {
        try {
            # Fallback to local unstaged/staged diff
            $rawOutput3 = git diff --name-only HEAD 2>&1
            $changedFiles = @($rawOutput3 | Where-Object { $_ -is [string] -and $_ -notmatch '^(warning:|fatal:)' -and $_.Trim() -ne "" })
        } catch {
            $changedFiles = @()
        }
    }
    $ErrorActionPreference = $prevEap

    Write-Host "Evaluating $(($changedFiles | Measure-Object).Count) changed file(s)..." -ForegroundColor Cyan

    foreach ($file in $changedFiles) {
        $norm = $file.Replace("\", "/")

        # Check global build triggers
        foreach ($gt in $globalTriggers) {
            if ($norm -eq $gt) {
                $hasCodeChanges = $true
                $allAffected = $true
                Write-Host "  Trigger: Global file modified -> $norm" -ForegroundColor Yellow
            }
        }

        # Check package-specific paths
        foreach ($pkg in $packageMap.Keys) {
            foreach ($pat in $packageMap[$pkg].patterns) {
                if ($norm.StartsWith($pat)) {
                    $hasCodeChanges = $true
                    [void]$affectedPackages.Add($pkg)
                    Write-Host "  Trigger: $pkg affected by -> $norm" -ForegroundColor Green
                }
            }
        }
    }

    if ($allAffected) {
        foreach ($pkg in $packageMap.Keys) {
            [void]$affectedPackages.Add($pkg)
        }
    }
}

$matrixInclude = @()
foreach ($pkg in $packageMap.Keys) {
    if ($affectedPackages.Contains($pkg)) {
        $info = $packageMap[$pkg]
        $matrixInclude += [ordered]@{
            name = $pkg
            config = $info.config
            "test-dir" = $info.patterns[1].TrimEnd('/')
            "output-dir" = $info.outputDir
            "artifact-name" = $info.artifact
        }
    }
}

# Ensure matrix is always a valid JSON array format `[{...}]`
if ($matrixInclude.Count -eq 0) {
    $matrixJson = "[]"
} elseif ($matrixInclude.Count -eq 1) {
    $singleJson = $matrixInclude[0] | ConvertTo-Json -Compress
    $matrixJson = "[$singleJson]"
} else {
    $matrixJson = $matrixInclude | ConvertTo-Json -Compress
}

Write-Host "`nSummary:" -ForegroundColor Cyan
Write-Host "  Has code changes        : $hasCodeChanges"
Write-Host "  Affected packages count : $($affectedPackages.Count)"
Write-Host "  Matrix JSON             : $matrixJson"

# Output for GitHub Actions
if ($env:GITHUB_OUTPUT) {
    $hasChangesStr = if ($hasCodeChanges) { "true" } else { "false" }
    $hasPkgsStr = if ($affectedPackages.Count -gt 0) { "true" } else { "false" }

    "has_code_changes=$hasChangesStr" | Out-File -FilePath $env:GITHUB_OUTPUT -Append -Encoding utf8
    "has_affected_packages=$hasPkgsStr" | Out-File -FilePath $env:GITHUB_OUTPUT -Append -Encoding utf8
    "affected_count=$($affectedPackages.Count)" | Out-File -FilePath $env:GITHUB_OUTPUT -Append -Encoding utf8
    "matrix=$matrixJson" | Out-File -FilePath $env:GITHUB_OUTPUT -Append -Encoding utf8
}
