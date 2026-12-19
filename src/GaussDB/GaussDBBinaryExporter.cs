using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using HuaweiCloud.GaussDB.BackendMessages;
using HuaweiCloud.GaussDB.Internal;
using HuaweiCloud.GaussDB.Internal.Postgres;
using HuaweiCloud.GaussDBTypes;
using static HuaweiCloud.GaussDB.Util.Statics;

namespace HuaweiCloud.GaussDB;

/// <summary>
/// Provides an API for a binary COPY TO operation, a high-performance data export mechanism from
/// a PostgreSQL table. Initiated by <see cref="GaussDBConnection.BeginBinaryExport(string)"/>
/// </summary>
public sealed class GaussDBBinaryExporter : ICancelable
{
    const int BeforeRow = -2;
    const int BeforeColumn = -1;
    // Binary COPY ends its file-format payload with Int16 -1 before the protocol-level CopyDone.
    const short BinaryCopyTrailer = -1;
    // GaussDB/openGauss may set file_has_encoding and place a 2-byte encoding marker in the header
    // extension area. The driver does not interpret that value; it only consumes the declared bytes
    // so row decoding remains aligned with the first real field.
    const int FileHasEncodingFlag = 1 << 15;
    const int SupportedCopyFlags = FileHasEncodingFlag;

    #region Fields and Properties

    GaussDBConnector _connector;
    GaussDBReadBuffer _buf;
    bool _isConsumed, _isDisposed;

    short _column;
    // The actual number of columns in the current row payload. Some servers emit the last row and the
    // binary trailer inside a single CopyData message, so this must be tracked independently from NumColumns.
    int _currentRowColumnCount;
    ulong _rowsExported;

    PgReader PgReader => _buf.PgReader;

    /// <summary>
    /// The number of columns, as returned from the backend in the CopyInResponse.
    /// </summary>
    int NumColumns { get; set; }

    PgConverterInfo[] _columnInfoCache;

    readonly ILogger _copyLogger;

    /// <summary>
    /// Current timeout
    /// </summary>
    public TimeSpan Timeout
    {
        set => _buf.Timeout = value;
    }

    #endregion

    #region Construction / Initialization

    internal GaussDBBinaryExporter(GaussDBConnector connector)
    {
        _connector = connector;
        _buf = connector.ReadBuffer;
        _column = BeforeRow;
        _currentRowColumnCount = 0;
        _columnInfoCache = null!;
        _copyLogger = connector.LoggingConfiguration.CopyLogger;
    }

    internal async Task Init(string copyToCommand, bool async, CancellationToken cancellationToken = default)
    {
        await _connector.WriteQuery(copyToCommand, async, cancellationToken).ConfigureAwait(false);
        await _connector.Flush(async, cancellationToken).ConfigureAwait(false);

        using var registration = _connector.StartNestedCancellableOperation(cancellationToken, attemptPgCancellation: false);

        // From this point on the connection only carries the COPY data stream and protocol messages
        // belonging to this export; keep the buffer from over-reading past the requested bytes so
        // CopyData payloads never get pulled in before their message header is parsed.
        _buf.SetCopyFillMode();

        CopyOutResponseMessage copyOutResponse;
        var msg = await _connector.ReadMessage(async).ConfigureAwait(false);
        switch (msg.Code)
        {
        case BackendMessageCode.CopyOutResponse:
            copyOutResponse = (CopyOutResponseMessage)msg;
            if (!copyOutResponse.IsBinary)
            {
                throw _connector.Break(
                    new ArgumentException("copyToCommand triggered a text transfer, only binary is allowed",
                        nameof(copyToCommand)));
            }
            break;
        case BackendMessageCode.CommandComplete:
            throw new InvalidOperationException(
                "This API only supports import/export from the client, i.e. COPY commands containing TO/FROM STDIN. " +
                "To import/export with files on your PostgreSQL machine, simply execute the command with ExecuteNonQuery. " +
                "Note that your data has been successfully imported/exported.");
        default:
            throw _connector.UnexpectedMessageReceived(msg.Code);
        }

        NumColumns = copyOutResponse.NumColumns;
        _columnInfoCache = new PgConverterInfo[NumColumns];
        _rowsExported = 0;
        await ReadHeader(async).ConfigureAwait(false);
    }

    async Task ReadHeader(bool async)
    {
        var msg = await _connector.ReadMessage(async).ConfigureAwait(false);
        // Field reads may cross CopyData message boundaries (servers are free to split the COPY stream
        // at arbitrary offsets, e.g. in the middle of a row or even a single field); make the read
        // buffer consume subsequent CopyData headers transparently instead of decoding them as data.
        _buf.SetCopyDataMessageEnd(_buf.CumulativeReadPosition + Expect<CopyDataMessage>(msg, _connector).Length);
        var headerLen = GaussDBRawCopyStream.BinarySignature.Length + 4 + 4;
        await _buf.Ensure(headerLen, async).ConfigureAwait(false);

        foreach (var t in GaussDBRawCopyStream.BinarySignature)
            if (_buf.ReadByte() != t)
                throw new GaussDBException("Invalid COPY binary signature at beginning!");

        var flags = _buf.ReadInt32();
        if ((flags & ~SupportedCopyFlags) != 0)
            throw new NotSupportedException("Unsupported flags in COPY operation");

        var headerExtensionLength = _buf.ReadInt32();
        if (headerExtensionLength < 0)
            throw new GaussDBException("Invalid COPY binary header extension length");
        if (headerExtensionLength > 0)
        {
            // The extension payload can carry server-specific metadata, including the 2-byte file
            // encoding marker associated with file_has_encoding. We treat it as opaque and skip it.
            await _buf.Ensure(headerExtensionLength, async).ConfigureAwait(false);
            _buf.Skip(headerExtensionLength);
        }
    }

    #endregion

    #region Read

    /// <summary>
    /// Starts reading a single row, must be invoked before reading any columns.
    /// </summary>
    /// <returns>
    /// The number of columns in the row. -1 if there are no further rows.
    /// Note: This will currently be the same value for all rows, but this may change in the future.
    /// </returns>
    public int StartRow() => StartRow(false).GetAwaiter().GetResult();

    /// <summary>
    /// Starts reading a single row, must be invoked before reading any columns.
    /// </summary>
    /// <returns>
    /// The number of columns in the row. -1 if there are no further rows.
    /// Note: This will currently be the same value for all rows, but this may change in the future.
    /// </returns>
    public ValueTask<int> StartRowAsync(CancellationToken cancellationToken = default) => StartRow(true, cancellationToken);

    async ValueTask<int> StartRow(bool async, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (_isConsumed)
            return -1;

        using var registration = _connector.StartNestedCancellableOperation(cancellationToken);

        // Consume and advance any active column.
        if (_column >= 0)
        {
            if (async)
                await PgReader.CommitAsync().ConfigureAwait(false);
            else
                PgReader.Commit();
            _column++;
        }

        // The first row can begin in the header CopyData, and the last row can share a CopyData message
        // with the binary trailer. Only read the next backend message after the current payload is fully
        // consumed; otherwise a trailing CopyDone can be mistaken for a row payload boundary.
        var atRowBoundary = _column == BeforeRow || _column == _currentRowColumnCount;
        if (atRowBoundary && _buf.CopyDataMessageFullyConsumed)
        {
            // The next bytes belong to a protocol message header; lift the COPY data boundary while
            // we parse it, and re-arm it below if another CopyData payload follows.
            _buf.ClearCopyDataMessageEnd();
            var msg = await _connector.ReadMessage(async).ConfigureAwait(false);
            switch (msg.Code)
            {
            case BackendMessageCode.CopyData:
                _buf.SetCopyDataMessageEnd(_buf.CumulativeReadPosition + ((CopyDataMessage)msg).Length);
                break;
            case BackendMessageCode.CopyDone:
                // PostgreSQL binary COPY normally ends with an Int16 -1 trailer inside the last CopyData
                // payload. Some GaussDB/openGauss paths skip that file-format trailer and go straight to
                // protocol-level CopyDone after the last row, so accept CopyDone only when we are already
                // at a row boundary.
                await ConsumeCopyCompletionMessages(async).ConfigureAwait(false);
                _column = BeforeRow;
                _isConsumed = true;
                _buf.ClearCopyDataMessageEnd();
                _buf.ClearCopyFillMode();
                return -1;
            default:
                throw _connector.UnexpectedMessageReceived(msg.Code);
            }
        }
        else if (!atRowBoundary)
            ThrowHelper.ThrowInvalidOperationException("Already in the middle of a row");

        await _buf.Ensure(2, async).ConfigureAwait(false);

        var numColumns = _buf.ReadInt16();
        // In the binary COPY file format, the per-row column count is Int16 -1 for EOF, and the server
        // still follows it with the protocol-level CopyDone message.
        if (numColumns == BinaryCopyTrailer)
        {
            // The COPY data stream is over; CopyDone and the completion messages that follow are regular
            // protocol messages, so lift the boundary guard before parsing them.
            _buf.ClearCopyDataMessageEnd();
            _buf.ClearCopyFillMode();
            Expect<CopyDoneMessage>(await _connector.ReadMessage(async).ConfigureAwait(false), _connector);
            await ConsumeCopyCompletionMessages(async).ConfigureAwait(false);
            _column = BeforeRow;
            _isConsumed = true;
            return -1;
        }

        //Debug.Assert(numColumns == NumColumns);

        _column = BeforeColumn;
        _currentRowColumnCount = numColumns;
        _rowsExported++;
        return numColumns;
    }

    async Task ConsumeCopyCompletionMessages(bool async)
    {
        Expect<CommandCompleteMessage>(await _connector.ReadMessage(async).ConfigureAwait(false), _connector);
        Expect<ReadyForQueryMessage>(await _connector.ReadMessage(async).ConfigureAwait(false), _connector);
    }

    /// <summary>
    /// Reads the current column, returns its value and moves ahead to the next column.
    /// If the column is null an exception is thrown.
    /// </summary>
    /// <typeparam name="T">
    /// The type of the column to be read. This must correspond to the actual type or data
    /// corruption will occur. If in doubt, use <see cref="Read{T}(GaussDBDbType)"/> to manually
    /// specify the type.
    /// </typeparam>
    /// <returns>The value of the column</returns>
    public T Read<T>()
        => Read<T>(null);

    /// <summary>
    /// Reads the current column, returns its value and moves ahead to the next column.
    /// If the column is null an exception is thrown.
    /// </summary>
    /// <typeparam name="T">
    /// The type of the column to be read. This must correspond to the actual type or data
    /// corruption will occur. If in doubt, use <see cref="Read{T}(GaussDBDbType)"/> to manually
    /// specify the type.
    /// </typeparam>
    /// <returns>The value of the column</returns>
    public ValueTask<T> ReadAsync<T>(CancellationToken cancellationToken = default)
        => ReadAsync<T>(null, cancellationToken);

    /// <summary>
    /// Reads the current column, returns its value according to <paramref name="type"/> and
    /// moves ahead to the next column.
    /// If the column is null an exception is thrown.
    /// </summary>
    /// <param name="type">
    /// In some cases <typeparamref name="T"/> isn't enough to infer the data type coming in from the
    /// database. This parameter can be used to unambiguously specify the type. An example is the JSONB
    /// type, for which <typeparamref name="T"/> will be a simple string but for which
    /// <paramref name="type"/> must be specified as <see cref="GaussDBDbType.Jsonb"/>.
    /// </param>
    /// <typeparam name="T">The .NET type of the column to be read.</typeparam>
    /// <returns>The value of the column</returns>
    public T Read<T>(GaussDBDbType type)
        => Read<T>((GaussDBDbType?)type);

    /// <summary>
    /// Reads the current column, returns its value according to <paramref name="type"/> and
    /// moves ahead to the next column.
    /// If the column is null an exception is thrown.
    /// </summary>
    /// <param name="type">
    /// In some cases <typeparamref name="T"/> isn't enough to infer the data type coming in from the
    /// database. This parameter can be used to unambiguously specify the type. An example is the JSONB
    /// type, for which <typeparamref name="T"/> will be a simple string but for which
    /// <paramref name="type"/> must be specified as <see cref="GaussDBDbType.Jsonb"/>.
    /// </param>
    /// <param name="cancellationToken">
    /// An optional token to cancel the asynchronous operation. The default value is <see cref="CancellationToken.None"/>.
    /// </param>
    /// <typeparam name="T">The .NET type of the column to be read.</typeparam>
    /// <returns>The value of the column</returns>
    public ValueTask<T> ReadAsync<T>(GaussDBDbType type, CancellationToken cancellationToken = default)
        => ReadAsync<T>((GaussDBDbType?)type, cancellationToken);

    T Read<T>(GaussDBDbType? type)
    {
        ThrowIfNotOnRow();

        if (!IsInitializedAndAtStart)
            MoveNextColumn(resumableOp: false);

        var reader = PgReader;
        try
        {
            if (reader.FieldIsDbNull)
                return DbNullOrThrow<T>();

            var info = GetInfo(typeof(T), type, out var asObject);

            reader.StartRead(info.BufferRequirement);
            var result = asObject
                ? (T)info.Converter.ReadAsObject(reader)
                : info.Converter.UnsafeDowncast<T>().Read(reader);
            reader.EndRead();

            return result;
        }
        finally
        {
            // Don't delay committing the current column, just do it immediately (as opposed to on the next action: Read, IsNull, Skip).
            // Zero length columns would otherwise create an edge-case where we'd have to immediately commit as we won't know whether we're at the end.
            // To guarantee the commit happens in that case we would still need this try finally, at which point it's just better to be consistent.
            reader.Commit();
        }
    }

    async ValueTask<T> ReadAsync<T>(GaussDBDbType? type, CancellationToken cancellationToken)
    {
        ThrowIfNotOnRow();

        using var registration = _connector.StartNestedCancellableOperation(cancellationToken, attemptPgCancellation: false);

        if (!IsInitializedAndAtStart)
            await MoveNextColumnAsync(resumableOp: false).ConfigureAwait(false);

        var reader = PgReader;
        try
        {
            if (reader.FieldIsDbNull)
                return DbNullOrThrow<T>();

            var info = GetInfo(typeof(T), type, out var asObject);

            await reader.StartReadAsync(info.BufferRequirement, cancellationToken).ConfigureAwait(false);
            var result = asObject
                ? (T)await info.Converter.ReadAsObjectAsync(reader, cancellationToken).ConfigureAwait(false)
                : await info.Converter.UnsafeDowncast<T>().ReadAsync(reader, cancellationToken).ConfigureAwait(false);
            await reader.EndReadAsync().ConfigureAwait(false);

            return result;
        }
        finally
        {
            // Don't delay committing the current column, just do it immediately (as opposed to on the next action: Read, IsNull, Skip).
            // Zero length columns would otherwise create an edge-case where we'd have to immediately commit as we won't know whether we're at the end.
            // To guarantee the commit happens in that case we would still need this try finally, at which point it's just better to be consistent.
            await reader.CommitAsync().ConfigureAwait(false);
        }
    }

    static T DbNullOrThrow<T>()
    {
        // When T is a Nullable<T>, we support returning null
        if (default(T) is null && typeof(T).IsValueType)
            return default!;
        throw new InvalidCastException("Column is null");
    }

    PgConverterInfo GetInfo(Type type, GaussDBDbType? gaussdbDbType, out bool asObject)
    {
        ref var cachedInfo = ref _columnInfoCache[_column];
        var converterInfo = cachedInfo.IsDefault ? cachedInfo = CreateConverterInfo(type, gaussdbDbType) : cachedInfo;
        asObject = converterInfo.IsBoxingConverter;
        return converterInfo;
    }

    PgConverterInfo CreateConverterInfo(Type type, GaussDBDbType? gaussdbDbType = null)
    {
        var options = _connector.SerializerOptions;
        PgTypeId? pgTypeId = null;
        if (gaussdbDbType.HasValue)
        {
            pgTypeId = gaussdbDbType.Value.ToDataTypeName() is { } name
                ? options.GetCanonicalTypeId(name)
                // Handle plugin types via lookup.
                : GetRepresentationalOrDefault(gaussdbDbType.Value.ToUnqualifiedDataTypeNameOrThrow());
        }
        var info = options.GetTypeInfoInternal(type, pgTypeId)
                   ?? throw new NotSupportedException($"Reading is not supported for type '{type}'{(gaussdbDbType is null ? "" : $" and GaussDBDbType '{gaussdbDbType}'")}");

        // Binary export has no type info so we only do caller-directed interpretation of data.
        return info.Bind(new Field("?",
            info.PgTypeId ?? ((PgResolverTypeInfo)info).GetDefaultResolution(null).PgTypeId, -1), DataFormat.Binary);

        PgTypeId GetRepresentationalOrDefault(string dataTypeName)
        {
            var type = options.DatabaseInfo.GetPostgresType(dataTypeName);
            return options.ToCanonicalTypeId(type.GetRepresentationalType());
        }
    }

    /// <summary>
    /// Returns whether the current column is null.
    /// </summary>
    public bool IsNull
    {
        get
        {
            ThrowIfNotOnRow();
            if (!IsInitializedAndAtStart)
                MoveNextColumn(resumableOp: true);

            return PgReader.FieldIsDbNull;
        }
    }

    /// <summary>
    /// Skips the current column without interpreting its value.
    /// </summary>
    public void Skip()
    {
        ThrowIfNotOnRow();

        if (!IsInitializedAndAtStart)
            MoveNextColumn(resumableOp: false);

        PgReader.Commit();
    }

    /// <summary>
    /// Skips the current column without interpreting its value.
    /// </summary>
    public async Task SkipAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfNotOnRow();

        using var registration = _connector.StartNestedCancellableOperation(cancellationToken);

        if (!IsInitializedAndAtStart)
            await MoveNextColumnAsync(resumableOp: false).ConfigureAwait(false);

        await PgReader.CommitAsync().ConfigureAwait(false);
    }

    #endregion

    #region Utilities

    bool IsInitializedAndAtStart => PgReader.Initialized && (PgReader.FieldIsDbNull || PgReader.FieldAtStart);

    void MoveNextColumn(bool resumableOp)
    {
        PgReader.Commit();

        if (_column + 1 == _currentRowColumnCount)
            ThrowHelper.ThrowInvalidOperationException("No more columns left in the current row");
        _column++;
        _buf.Ensure(sizeof(int));
        var columnLen = _buf.ReadInt32();
        PgReader.Init(columnLen, DataFormat.Binary, resumableOp);
    }

    async ValueTask MoveNextColumnAsync(bool resumableOp)
    {
        await PgReader.CommitAsync().ConfigureAwait(false);

        if (_column + 1 == _currentRowColumnCount)
            ThrowHelper.ThrowInvalidOperationException("No more columns left in the current row");
        _column++;
        await _buf.Ensure(sizeof(int), async: true).ConfigureAwait(false);
        var columnLen = _buf.ReadInt32();
        PgReader.Init(columnLen, DataFormat.Binary, resumableOp);
    }

    void ThrowIfNotOnRow()
    {
        ThrowIfDisposed();
        if (_column is BeforeRow)
            ThrowHelper.ThrowInvalidOperationException("Not reading a row");
    }

    void ThrowIfDisposed()
    {
        if (_isDisposed)
            ThrowHelper.ThrowObjectDisposedException(nameof(GaussDBBinaryExporter), "The COPY operation has already ended.");
    }

    #endregion

    #region Cancel / Close / Dispose

    /// <summary>
    /// Cancels an ongoing export.
    /// </summary>
    public void Cancel() => _connector.PerformImmediateUserCancellation();

    /// <summary>
    /// Async cancels an ongoing export.
    /// </summary>
    public Task CancelAsync()
    {
        Cancel();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Completes that binary export and sets the connection back to idle state
    /// </summary>
    public void Dispose() => DisposeAsync(async: false).GetAwaiter().GetResult();

    /// <summary>
    /// Async completes that binary export and sets the connection back to idle state
    /// </summary>
    /// <returns></returns>
    public ValueTask DisposeAsync() => DisposeAsync(async: true);

    async ValueTask DisposeAsync(bool async)
    {
        if (_isDisposed)
            return;

        if (_isConsumed)
        {
            LogMessages.BinaryCopyOperationCompleted(_copyLogger, _rowsExported, _connector.Id);
        }
        else if (!_connector.IsBroken)
        {
            try
            {
                using var registration = _connector.StartNestedCancellableOperation(attemptPgCancellation: false);
                // Be sure to commit the reader.
                if (async)
                     await PgReader.CommitAsync().ConfigureAwait(false);
                else
                    PgReader.Commit();
                // Finish the current CopyData message
                await _buf.Skip(async, _buf.CopyDataMessageRemaining).ConfigureAwait(false);
                // The COPY data stream is fully consumed; resume normal message parsing.
                _buf.ClearCopyDataMessageEnd();
                _buf.ClearCopyFillMode();
                // Read to the end
                _connector.SkipUntil(BackendMessageCode.CopyDone);
                // We intentionally do not pass a CancellationToken since we don't want to cancel cleanup
                Expect<CommandCompleteMessage>(await _connector.ReadMessage(async).ConfigureAwait(false), _connector);
                Expect<ReadyForQueryMessage>(await _connector.ReadMessage(async).ConfigureAwait(false), _connector);
            }
            catch (OperationCanceledException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled })
            {
                LogMessages.CopyOperationCancelled(_copyLogger, _connector.Id);
            }
            catch (Exception e)
            {
                LogMessages.ExceptionWhenDisposingCopyOperation(_copyLogger, _connector.Id, e);
            }
        }

        _connector.EndUserAction();
        Cleanup();

        void Cleanup()
        {
            Debug.Assert(!_isDisposed);
            var connector = _connector;

            if (!ReferenceEquals(connector, null))
            {
                connector.CurrentCopyOperation = null;
                _connector.Connection?.EndBindingScope(ConnectorBindingScope.Copy);
                _connector = null!;
            }

            _buf = null!;
            _isDisposed = true;
        }
    }

    #endregion
}
