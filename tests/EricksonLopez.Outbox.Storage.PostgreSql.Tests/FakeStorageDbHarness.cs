// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

internal sealed record RecordedStorageCommand(
    string CommandText,
    DbTransaction? Transaction,
    IReadOnlyList<(string Name, object? Value)> Parameters,
    IReadOnlyList<DbParameter>? RawParameters = null);

internal sealed class FakeStorageDbConnection : DbConnection
{
    private ConnectionState _state;

    public FakeStorageDbConnection(ConnectionState initialState = ConnectionState.Closed)
    {
        _state = initialState;
    }

    public int OpenAsyncCount { get; private set; }
    public int DisposeCount { get; private set; }
    public int DisposeAsyncCount { get; private set; }
    public int BeginTransactionCount { get; private set; }
    public int CommitCount { get; private set; }
    public int RollbackCount { get; private set; }
    public List<RecordedStorageCommand> ExecutedCommands { get; } = [];
    public Func<FakeStorageDbCommand, int>? OnExecuteNonQuery { get; set; }
    public Func<FakeStorageDbCommand, object?>? OnExecuteScalar { get; set; }
    public Func<FakeStorageDbCommand, DbDataReader>? OnExecuteReader { get; set; }

    [AllowNull]
    public override string ConnectionString { get; set; } = string.Empty;
    public override string Database => "fake";
    public override string DataSource => "fake";
    public override string ServerVersion => "1.0";
    public override ConnectionState State => _state;
    public override bool CanCreateBatch => true;

    public override void ChangeDatabase(string databaseName) { }
    public override void Close() => _state = ConnectionState.Closed;
    public override void Open() => _state = ConnectionState.Open;

    public override Task OpenAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        OpenAsyncCount++;
        _state = ConnectionState.Open;
        return Task.CompletedTask;
    }

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
    {
        BeginTransactionCount++;
        return new FakeStorageDbTransaction(this, isolationLevel);
    }

    protected override DbCommand CreateDbCommand() => new FakeStorageDbCommand(this);
    protected override DbBatch CreateDbBatch() => new FakeStorageDbBatch(this);

    internal void NotifyCommit() => CommitCount++;
    internal void NotifyRollback() => RollbackCount++;

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            DisposeCount++;
            _state = ConnectionState.Closed;
        }
        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        DisposeAsyncCount++;
        _state = ConnectionState.Closed;
        await base.DisposeAsync().ConfigureAwait(false);
    }

    internal void Record(FakeStorageDbCommand cmd)
    {
        var list = new List<(string Name, object? Value)>(cmd.Parameters.Count);
        var raw = new List<DbParameter>(cmd.Parameters.Count);
        for (int i = 0; i < cmd.Parameters.Count; i++)
        {
            var p = cmd.Parameters[i];
            list.Add((p.ParameterName, p.Value));
            raw.Add(p);
        }

        ExecutedCommands.Add(new RecordedStorageCommand(cmd.CommandText, cmd.Transaction, list, raw));
    }

    internal void RecordBatch(FakeStorageDbBatch batch)
    {
        foreach (DbBatchCommand bc in batch.BatchCommands)
        {
            var list = new List<(string Name, object? Value)>(bc.Parameters.Count);
            var raw = new List<DbParameter>(bc.Parameters.Count);
            for (int i = 0; i < bc.Parameters.Count; i++)
            {
                var p = bc.Parameters[i];
                list.Add((p.ParameterName, p.Value));
                raw.Add(p);
            }
            ExecutedCommands.Add(new RecordedStorageCommand(bc.CommandText, batch.Transaction, list, raw));
        }
    }
}

internal sealed class FakeStorageDbTransaction : DbTransaction
{
    private readonly FakeStorageDbConnection _connection;
    private readonly IsolationLevel _isolationLevel;

    public FakeStorageDbTransaction(FakeStorageDbConnection connection, IsolationLevel isolationLevel = IsolationLevel.ReadCommitted)
    {
        _connection = connection;
        _isolationLevel = isolationLevel;
    }

    public override IsolationLevel IsolationLevel => _isolationLevel;
    protected override DbConnection DbConnection => _connection;
    public override void Commit() => _connection.NotifyCommit();
    public override void Rollback() => _connection.NotifyRollback();
    public override Task CommitAsync(CancellationToken cancellationToken = default)
    {
        Commit();
        return Task.CompletedTask;
    }
    public override Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        Rollback();
        return Task.CompletedTask;
    }
}

internal sealed class FakeStorageDbBatch : DbBatch
{
    private readonly FakeStorageDbConnection _connection;
    private readonly FakeStorageDbBatchCommandCollection _commands = new();

    public FakeStorageDbBatch(FakeStorageDbConnection connection)
    {
        _connection = connection;
    }

    protected override DbBatchCommandCollection DbBatchCommands => _commands;
    protected override DbConnection? DbConnection { get; set; }
    protected override DbTransaction? DbTransaction { get; set; }
    public override int Timeout { get; set; }
    public override void Cancel() { }
    public override void Prepare() { }
    public override Task PrepareAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    protected override DbBatchCommand CreateDbBatchCommand() => new FakeStorageDbBatchCommand();

    public override int ExecuteNonQuery()
    {
        _connection.RecordBatch(this);
        return _commands.Count;
    }

    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken = default)
    {
        _connection.RecordBatch(this);
        return Task.FromResult(_commands.Count);
    }

    public override object? ExecuteScalar()
    {
        _connection.RecordBatch(this);
        return null;
    }

    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken = default)
    {
        _connection.RecordBatch(this);
        return Task.FromResult<object?>(null);
    }

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new FakeStorageDbDataReader(Array.Empty<object?[]>(), Array.Empty<string>());
    protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => Task.FromResult<DbDataReader>(new FakeStorageDbDataReader(Array.Empty<object?[]>(), Array.Empty<string>()));
}

internal sealed class FakeStorageDbBatchCommand : DbBatchCommand
{
    private readonly FakeStorageDbParameterCollection _parameters = new();
    [AllowNull]
    public override string CommandText { get; set; } = string.Empty;
    public override CommandType CommandType { get; set; } = CommandType.Text;
    public override int RecordsAffected => 0;
    protected override DbParameterCollection DbParameterCollection => _parameters;
    public override bool CanCreateParameter => true;
    public override DbParameter CreateParameter() => new FakeStorageDbParameter();
}

internal sealed class FakeStorageDbBatchCommandCollection : DbBatchCommandCollection
{
    private readonly List<DbBatchCommand> _items = [];
    public override int Count => _items.Count;
    public override bool IsReadOnly => false;
    public override void Add(DbBatchCommand item) => _items.Add(item);
    public override void Clear() => _items.Clear();
    public override bool Contains(DbBatchCommand item) => _items.Contains(item);
    public override void CopyTo(DbBatchCommand[] array, int arrayIndex) => _items.CopyTo(array, arrayIndex);
    public override IEnumerator<DbBatchCommand> GetEnumerator() => _items.GetEnumerator();
    public override int IndexOf(DbBatchCommand item) => _items.IndexOf(item);
    public override void Insert(int index, DbBatchCommand item) => _items.Insert(index, item);
    public override bool Remove(DbBatchCommand item) => _items.Remove(item);
    public override void RemoveAt(int index) => _items.RemoveAt(index);
    protected override DbBatchCommand GetBatchCommand(int index) => _items[index];
    protected override void SetBatchCommand(int index, DbBatchCommand batchCommand) => _items[index] = batchCommand;
}

internal sealed class FakeStorageDbCommand : DbCommand
{
    private readonly FakeStorageDbConnection _connection;
    private readonly FakeStorageDbParameterCollection _parameters = new();

    public FakeStorageDbCommand(FakeStorageDbConnection connection)
    {
        _connection = connection;
    }

    [AllowNull]
    public override string CommandText { get; set; } = string.Empty;
    public override int CommandTimeout { get; set; }
    public override CommandType CommandType { get; set; } = CommandType.Text;
    public override bool DesignTimeVisible { get; set; }
    public override UpdateRowSource UpdatedRowSource { get; set; }
    protected override DbConnection? DbConnection { get; set; }
    protected override DbParameterCollection DbParameterCollection => _parameters;
    protected override DbTransaction? DbTransaction { get; set; }

    public override void Cancel() { }
    public override void Prepare() { }
    protected override DbParameter CreateDbParameter() => new FakeStorageDbParameter();

    public override int ExecuteNonQuery()
    {
        _connection.Record(this);
        return _connection.OnExecuteNonQuery?.Invoke(this) ?? 0;
    }

    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        _connection.Record(this);
        return Task.FromResult(_connection.OnExecuteNonQuery?.Invoke(this) ?? 0);
    }

    public override object? ExecuteScalar()
    {
        _connection.Record(this);
        return _connection.OnExecuteScalar?.Invoke(this);
    }

    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        _connection.Record(this);
        return Task.FromResult(_connection.OnExecuteScalar?.Invoke(this));
    }

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        _connection.Record(this);
        return _connection.OnExecuteReader?.Invoke(this) ?? new FakeStorageDbDataReader(Array.Empty<object?[]>(), Array.Empty<string>());
    }

    protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        _connection.Record(this);
        return Task.FromResult(_connection.OnExecuteReader?.Invoke(this) ?? new FakeStorageDbDataReader(Array.Empty<object?[]>(), Array.Empty<string>()));
    }
}

internal sealed class FakeStorageDbParameter : DbParameter
{
    public override DbType DbType { get; set; }
    public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
    public override bool IsNullable { get; set; }
    [AllowNull]
    public override string ParameterName { get; set; } = string.Empty;
    public override int Size { get; set; }
    [AllowNull]
    public override string SourceColumn { get; set; } = string.Empty;
    public override bool SourceColumnNullMapping { get; set; }
    public override object? Value { get; set; }
    public override void ResetDbType() { }
}

internal sealed class FakeStorageDbParameterCollection : DbParameterCollection
{
    private readonly List<DbParameter> _items = [];

    public override int Count => _items.Count;
    public override object SyncRoot => ((ICollection)_items).SyncRoot;
    public override int Add(object value)
    {
        _items.Add((DbParameter)value);
        return _items.Count - 1;
    }

    public override void AddRange(Array values)
    {
        foreach (var v in values)
        {
            _items.Add((DbParameter)v!);
        }
    }

    public override void Clear() => _items.Clear();
    public override bool Contains(object value) => _items.Contains((DbParameter)value);
    public override bool Contains(string value) => IndexOf(value) >= 0;
    public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
    public override IEnumerator GetEnumerator() => _items.GetEnumerator();
    protected override DbParameter GetParameter(int index) => _items[index];
    protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
    public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
    public override int IndexOf(string parameterName) => _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.OrdinalIgnoreCase));
    public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
    public override void Remove(object value) => _items.Remove((DbParameter)value);
    public override void RemoveAt(int index) => _items.RemoveAt(index);
    public override void RemoveAt(string parameterName) => _items.RemoveAt(IndexOf(parameterName));
    protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
    protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
}

internal sealed class FakeStorageDbDataReader : DbDataReader
{
    private readonly IReadOnlyList<object?[]> _rows;
    private readonly string[] _columns;
    private int _index = -1;

    public FakeStorageDbDataReader(IReadOnlyList<object?[]> rows, string[] columns)
    {
        _rows = rows;
        _columns = columns;
    }

    public override int FieldCount => _columns.Length > 0 ? _columns.Length : (_rows.Count > 0 ? _rows[0].Length : 0);
    public override bool HasRows => _rows.Count > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => 0;
    public override int Depth => 0;
    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => GetValue(GetOrdinal(name));
    public override bool Read() => ++_index < _rows.Count;
    public override Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(Read());
    public override bool NextResult() => false;
    public override bool IsDBNull(int ordinal) => _rows[_index][ordinal] is null or DBNull;
    public override object GetValue(int ordinal) => _rows[_index][ordinal] ?? DBNull.Value;
    public override T GetFieldValue<T>(int ordinal) => (T)_rows[_index][ordinal]!;
    public override bool GetBoolean(int ordinal) => (bool)_rows[_index][ordinal]!;
    public override byte GetByte(int ordinal) => (byte)_rows[_index][ordinal]!;
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override char GetChar(int ordinal) => (char)_rows[_index][ordinal]!;
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override string GetDataTypeName(int ordinal) => string.Empty;
    public override DateTime GetDateTime(int ordinal) => (DateTime)_rows[_index][ordinal]!;
    public override decimal GetDecimal(int ordinal) => (decimal)_rows[_index][ordinal]!;
    public override double GetDouble(int ordinal) => (double)_rows[_index][ordinal]!;
    public override Type GetFieldType(int ordinal) => typeof(object);
    public override float GetFloat(int ordinal) => (float)_rows[_index][ordinal]!;
    public override Guid GetGuid(int ordinal) => (Guid)_rows[_index][ordinal]!;
    public override short GetInt16(int ordinal) => (short)_rows[_index][ordinal]!;
    public override int GetInt32(int ordinal) => (int)_rows[_index][ordinal]!;
    public override long GetInt64(int ordinal) => (long)_rows[_index][ordinal]!;
    public override string GetName(int ordinal) => _columns[ordinal];
    public override int GetOrdinal(string name)
    {
        for (int i = 0; i < _columns.Length; i++)
        {
            if (string.Equals(_columns[i], name, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }
        return -1;
    }

    public override string GetString(int ordinal) => (string)_rows[_index][ordinal]!;
    public override int GetValues(object[] values) => 0;
    public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
}
