// Copyright © Erickson Lopez. MIT License.
using System;
using System.Text.RegularExpressions;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Generates hardened PostgreSQL 16+ <c>SECURITY DEFINER</c> stored functions with pinned <c>search_path</c>
/// enabling least-privilege <c>NOBYPASSRLS</c> workers (such as <c>app_user</c>) to claim, complete, fail, and reclaim
/// outbox messages safely when <c>FORCE ROW LEVEL SECURITY</c> is enabled on the outbox table.
/// </summary>
public static partial class PostgreSqlOutboxRlsDdl
{
    [GeneratedRegex("^[a-zA-Z0-9_]+$", RegexOptions.None, 1000)]
    private static partial Regex SafeIdentifierRegex();

    /// <summary>
    /// Builds idempotent PostgreSQL DDL defining <c>claim_pending_messages</c>, <c>complete_outbox_message</c>,
    /// <c>fail_outbox_message</c>, <c>reclaim_stale_messages</c>, and <c>get_pending_count</c> as <c>SECURITY DEFINER</c> functions
    /// with <c>SET search_path = pg_catalog, {schema}</c>, unconditional <c>REVOKE ALL ... FROM PUBLIC</c>,
    /// and optional explicit <c>EXECUTE</c> grants to <paramref name="workerRole"/>.
    /// </summary>
    /// <param name="schema">The database schema containing the outbox table and worker functions.</param>
    /// <param name="table">The outbox table name.</param>
    /// <param name="lockOwnerColumn">The worker lease-owner column name.</param>
    /// <param name="leaseExpirationColumn">The worker lease-expiration timestamp column name.</param>
    /// <param name="tenantColumn">The tenant or company identifier column name.</param>
    /// <param name="workerRole">Optional PostgreSQL role granted <c>EXECUTE</c> privilege after revoking <c>PUBLIC</c>.</param>
    /// <param name="deleteOnDispatch">When <see langword="true"/>, <c>complete_outbox_message</c> deletes rows by default instead of soft-updating <c>state = 2</c>.</param>
    /// <returns>Idempotent PostgreSQL DDL script.</returns>
    /// <exception cref="ArgumentException">Any supplied SQL identifier (<paramref name="schema"/>, <paramref name="table"/>, <paramref name="lockOwnerColumn"/>, <paramref name="leaseExpirationColumn"/>, <paramref name="tenantColumn"/>, or <paramref name="workerRole"/>) is empty or contains invalid characters.</exception>
    public static string BuildSecurityDefinerWorkerFunctionsSql(
        string schema = "outbox",
        string table = "messages",
        string lockOwnerColumn = "locked_by",
        string leaseExpirationColumn = "locked_until",
        string tenantColumn = "company_id",
        string? workerRole = null,
        bool deleteOnDispatch = false)
    {
        ValidateIdentifier(schema, nameof(schema));
        ValidateIdentifier(table, nameof(table));
        ValidateIdentifier(lockOwnerColumn, nameof(lockOwnerColumn));
        ValidateIdentifier(leaseExpirationColumn, nameof(leaseExpirationColumn));
        ValidateIdentifier(tenantColumn, nameof(tenantColumn));
        if (!string.IsNullOrWhiteSpace(workerRole))
        {
            ValidateIdentifier(workerRole, nameof(workerRole));
        }

        var defaultDeleteLiteral = deleteOnDispatch ? "TRUE" : "FALSE";

        var revokeBlock = $"""

            REVOKE ALL ON FUNCTION "{schema}".claim_pending_messages(VARCHAR, INT, INT) FROM PUBLIC;
            REVOKE ALL ON FUNCTION "{schema}".complete_outbox_message(UUID, VARCHAR, BOOLEAN, BIGINT) FROM PUBLIC;
            REVOKE ALL ON FUNCTION "{schema}".fail_outbox_message(UUID, VARCHAR, TEXT, BOOLEAN, INT, BIGINT) FROM PUBLIC;
            REVOKE ALL ON FUNCTION "{schema}".reclaim_stale_messages(INT, INT, INT, INT) FROM PUBLIC;
            REVOKE ALL ON FUNCTION "{schema}".get_pending_count() FROM PUBLIC;
            """;

        var grantBlock = string.IsNullOrWhiteSpace(workerRole)
            ? string.Empty
            : $"""

            GRANT EXECUTE ON FUNCTION "{schema}".claim_pending_messages(VARCHAR, INT, INT) TO "{workerRole}";
            GRANT EXECUTE ON FUNCTION "{schema}".complete_outbox_message(UUID, VARCHAR, BOOLEAN, BIGINT) TO "{workerRole}";
            GRANT EXECUTE ON FUNCTION "{schema}".fail_outbox_message(UUID, VARCHAR, TEXT, BOOLEAN, INT, BIGINT) TO "{workerRole}";
            GRANT EXECUTE ON FUNCTION "{schema}".reclaim_stale_messages(INT, INT, INT, INT) TO "{workerRole}";
            GRANT EXECUTE ON FUNCTION "{schema}".get_pending_count() TO "{workerRole}";
            """;

        return $"""
            DROP FUNCTION IF EXISTS "{schema}".claim_pending_messages(VARCHAR, INT, INT);
            CREATE OR REPLACE FUNCTION "{schema}".claim_pending_messages(
                p_worker_id VARCHAR(64),
                p_batch_size INT DEFAULT 50,
                p_lock_duration_seconds INT DEFAULT 60
            )
            RETURNS TABLE (
                id UUID,
                "{tenantColumn}" UUID,
                type VARCHAR,
                payload JSONB,
                correlation_id VARCHAR,
                causation_id VARCHAR,
                headers_json JSONB,
                created_at TIMESTAMPTZ,
                processed_at TIMESTAMPTZ,
                deliver_at TIMESTAMPTZ,
                state INT,
                error TEXT,
                retry_count INT,
                fencing_token BIGINT
            )
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = pg_catalog, "{schema}"
            AS $$
            DECLARE
                v_lease_expiry TIMESTAMPTZ := clock_timestamp() + make_interval(secs => GREATEST(1, p_lock_duration_seconds));
            BEGIN
                RETURN QUERY
                WITH candidate_messages AS (
                    SELECT m.id, m.created_at
                    FROM "{schema}"."{table}" m
                    WHERE m.processed_at IS NULL
                      AND m.state IN (0, 3)
                      AND (m."{leaseExpirationColumn}" IS NULL OR m."{leaseExpirationColumn}" <= clock_timestamp())
                      AND (m.deliver_at IS NULL OR m.deliver_at <= clock_timestamp())
                    ORDER BY m.created_at ASC, m.id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT GREATEST(1, p_batch_size)
                ),
                claimed AS (
                    UPDATE "{schema}"."{table}" m
                    SET state = 1,
                        "{lockOwnerColumn}" = p_worker_id,
                        "{leaseExpirationColumn}" = v_lease_expiry,
                        fencing_token = m.fencing_token + 1,
                        updated_at = clock_timestamp()
                    FROM candidate_messages cm
                    WHERE m.id = cm.id AND m.created_at = cm.created_at
                    RETURNING
                        m.id,
                        m."{tenantColumn}",
                        m.type::varchar,
                        m.payload,
                        m.correlation_id::varchar,
                        m.causation_id::varchar,
                        m.headers_json,
                        m.created_at,
                        m.processed_at,
                        m.deliver_at,
                        m.state::int,
                        m.error,
                        m.retry_count,
                        m.fencing_token
                )
                SELECT * FROM claimed
                ORDER BY created_at ASC, id ASC;
            END;
            $$;

            DROP FUNCTION IF EXISTS "{schema}".complete_outbox_message(UUID, VARCHAR);
            DROP FUNCTION IF EXISTS "{schema}".complete_outbox_message(UUID, VARCHAR, BOOLEAN);
            CREATE OR REPLACE FUNCTION "{schema}".complete_outbox_message(
                p_message_id UUID,
                p_worker_id VARCHAR(64),
                p_delete_on_dispatch BOOLEAN DEFAULT {defaultDeleteLiteral},
                p_fencing_token BIGINT DEFAULT 0
            )
            RETURNS BOOLEAN
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = pg_catalog, "{schema}"
            AS $$
            DECLARE
                v_updated INT;
            BEGIN
                IF COALESCE(p_delete_on_dispatch, {defaultDeleteLiteral}) THEN
                    DELETE FROM "{schema}"."{table}" m
                    WHERE m.id = p_message_id
                      AND m.state = 1
                      AND m."{lockOwnerColumn}" = p_worker_id
                      AND (p_fencing_token = 0 OR m.fencing_token = p_fencing_token);
                ELSE
                    UPDATE "{schema}"."{table}" m
                    SET state = 2,
                        processed_at = clock_timestamp(),
                        updated_at = clock_timestamp(),
                        "{lockOwnerColumn}" = NULL,
                        "{leaseExpirationColumn}" = NULL
                    WHERE m.id = p_message_id
                      AND m.state = 1
                      AND m."{lockOwnerColumn}" = p_worker_id
                      AND (p_fencing_token = 0 OR m.fencing_token = p_fencing_token);
                END IF;
                GET DIAGNOSTICS v_updated = ROW_COUNT;
                RETURN v_updated > 0;
            END;
            $$;

            DROP FUNCTION IF EXISTS "{schema}".fail_outbox_message(UUID, VARCHAR, TEXT, BOOLEAN, INT);
            CREATE OR REPLACE FUNCTION "{schema}".fail_outbox_message(
                p_message_id UUID,
                p_worker_id VARCHAR(64),
                p_error TEXT,
                p_is_dead_letter BOOLEAN DEFAULT FALSE,
                p_max_backoff_seconds INT DEFAULT 3600,
                p_fencing_token BIGINT DEFAULT 0
            )
            RETURNS BOOLEAN
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = pg_catalog, "{schema}"
            AS $$
            DECLARE
                v_target_state INT := CASE WHEN p_is_dead_letter THEN 4 ELSE 3 END;
                v_updated INT;
            BEGIN
                UPDATE "{schema}"."{table}" m
                SET state = v_target_state,
                    updated_at = clock_timestamp(),
                    deliver_at = CASE
                        WHEN v_target_state = 3 THEN clock_timestamp() + LEAST((2^LEAST(m.retry_count, 11)::bigint * 10), GREATEST(1, p_max_backoff_seconds)::bigint) * INTERVAL '1 second'
                        ELSE m.deliver_at
                    END,
                    error = p_error,
                    retry_count = m.retry_count + 1,
                    "{lockOwnerColumn}" = NULL,
                    "{leaseExpirationColumn}" = NULL
                WHERE m.id = p_message_id
                  AND m.state = 1
                  AND m."{lockOwnerColumn}" = p_worker_id
                  AND (p_fencing_token = 0 OR m.fencing_token = p_fencing_token);
                GET DIAGNOSTICS v_updated = ROW_COUNT;
                RETURN v_updated > 0;
            END;
            $$;

            CREATE OR REPLACE FUNCTION "{schema}".reclaim_stale_messages(
                p_stale_seconds INT DEFAULT 300,
                p_max_age_days INT DEFAULT 30,
                p_reclaim_limit INT DEFAULT 1000,
                p_max_retry_count INT DEFAULT 5
            )
            RETURNS INT
            LANGUAGE plpgsql
            SECURITY DEFINER
            SET search_path = pg_catalog, "{schema}"
            AS $$
            DECLARE
                v_count INT;
            BEGIN
                WITH stale AS (
                    SELECT m.id, m.created_at
                    FROM "{schema}"."{table}" m
                    WHERE m.state = 1
                      AND ((m."{leaseExpirationColumn}" IS NOT NULL AND m."{leaseExpirationColumn}" <= clock_timestamp())
                           OR m.updated_at < clock_timestamp() - make_interval(secs => GREATEST(1, p_stale_seconds)))
                    LIMIT GREATEST(1, p_reclaim_limit)
                    FOR UPDATE SKIP LOCKED
                ),
                reclaimed AS (
                    UPDATE "{schema}"."{table}" m
                    SET state = CASE WHEN m.retry_count + 1 >= p_max_retry_count THEN 4 ELSE 0 END,
                        updated_at = clock_timestamp(),
                        "{lockOwnerColumn}" = NULL,
                        "{leaseExpirationColumn}" = NULL,
                        retry_count = m.retry_count + 1,
                        error = CASE
                            WHEN m.retry_count + 1 >= p_max_retry_count THEN 'Dead-lettered: Maximum retry limit exceeded during lease reclamation (poison message).'
                            ELSE m.error
                        END
                    FROM stale s
                    WHERE m.id = s.id AND m.created_at = s.created_at
                    RETURNING m.id
                )
                SELECT COUNT(*)::int INTO v_count FROM reclaimed;
                RETURN COALESCE(v_count, 0);
            END;
            $$;

            CREATE OR REPLACE FUNCTION "{schema}".get_pending_count()
            RETURNS BIGINT
            LANGUAGE sql
            SECURITY DEFINER
            SET search_path = pg_catalog, "{schema}"
            AS $$
                SELECT COUNT(*)::bigint
                FROM "{schema}"."{table}"
                WHERE processed_at IS NULL AND state IN (0, 3);
            $$;{revokeBlock}{grantBlock}
            """;
    }

    private static void ValidateIdentifier(string value, string paramName)
    {
        if (string.IsNullOrWhiteSpace(value) || !SafeIdentifierRegex().IsMatch(value))
        {
            throw new ArgumentException($"Invalid SQL identifier '{value}'.", paramName);
        }
    }
}
