// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Inbox.PostgreSql.Tests;

internal sealed record RecordedCommand(
    string CommandText,
    DbTransaction? Transaction,
    IReadOnlyList<(string Name, object? Value)> Parameters,
    IReadOnlyList<DbParameter> RawParameters);

internal sealed class FakeDbConnection : DbConnection
{
    private ConnectionState _state;

    public FakeDbConnection(ConnectionState initialState = ConnectionState.Closed)
    {
        _state = initialState;
    }

    public int OpenAsyncCount { get; private set; }
    public int DisposeCount { get; private set; }
    public int DisposeAsyncCount { get; private set; }
    public List<RecordedCommand> ExecutedCommands { get; } = [];
    public Func<FakeDbCommand, int>? OnExecuteNonQuery { get; set; }
    public Func<FakeDbCommand, object?>? OnExecuteScalar { get; set; }
    public Func<FakeDbCommand, DbDataReader>? OnExecuteReader { get; set; }

    [AllowNull]
    public override string ConnectionString { get; set; } = string.Empty;
    public override string Database => "fake";
    public override string DataSource => "fake";
    public override string ServerVersion => "1.0";
    public override ConnectionState State => _state;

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

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) =>
        new FakeDbTransaction(this, isolationLevel);

    protected override DbCommand CreateDbCommand() => new FakeDbCommand(this);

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

    internal void Record(FakeDbCommand cmd)
    {
        var list = new List<(string Name, object? Value)>(cmd.Parameters.Count);
        var raw = new List<DbParameter>(cmd.Parameters.Count);
        for (int i = 0; i < cmd.Parameters.Count; i++)
        {
            var p = cmd.Parameters[i];
            list.Add((p.ParameterName, p.Value));
            raw.Add(p);
        }

        ExecutedCommands.Add(new RecordedCommand(cmd.CommandText, cmd.Transaction, list, raw));
    }
}

internal sealed class FakeDbTransaction : DbTransaction
{
    private readonly DbConnection _connection;
    private readonly IsolationLevel _isolationLevel;

    public FakeDbTransaction(DbConnection connection, IsolationLevel isolationLevel = IsolationLevel.ReadCommitted)
    {
        _connection = connection;
        _isolationLevel = isolationLevel;
    }

    public override IsolationLevel IsolationLevel => _isolationLevel;
    protected override DbConnection DbConnection => _connection;
    public override void Commit() { }
    public override void Rollback() { }
}

internal sealed class FakeDbCommand : DbCommand
{
    private readonly FakeDbConnection _connection;
    private readonly FakeDbParameterCollection _parameters = new();

    public FakeDbCommand(FakeDbConnection connection)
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
    protected override DbParameter CreateDbParameter() => new FakeDbParameter();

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
        return _connection.OnExecuteReader?.Invoke(this) ?? new FakeDbDataReader(Array.Empty<object?[]>());
    }

    protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        _connection.Record(this);
        return Task.FromResult(_connection.OnExecuteReader?.Invoke(this) ?? new FakeDbDataReader(Array.Empty<object?[]>()));
    }
}

internal sealed class FakeDbParameter : DbParameter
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

internal sealed class FakeDbParameterCollection : DbParameterCollection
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

internal sealed class FakeDbDataReader : DbDataReader
{
    private readonly IReadOnlyList<object?[]> _rows;
    private int _index = -1;

    public FakeDbDataReader(IReadOnlyList<object?[]> rows)
    {
        _rows = rows;
    }

    public override int FieldCount => _rows.Count > 0 ? _rows[0].Length : 0;
    public override bool HasRows => _rows.Count > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => 0;
    public override int Depth => 0;
    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => throw new NotSupportedException();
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
    public override string GetName(int ordinal) => $"col{ordinal}";
    public override int GetOrdinal(string name) => throw new NotSupportedException();
    public override string GetString(int ordinal) => (string)_rows[_index][ordinal]!;
    public override int GetValues(object[] values) => 0;
    public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
}
