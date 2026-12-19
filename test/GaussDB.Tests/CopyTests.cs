using System;
using System.Buffers.Binary;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Specialized;
using System.Data;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using HuaweiCloud.GaussDB.Internal;
using HuaweiCloud.GaussDB.Tests.Support;
using HuaweiCloud.GaussDBTypes;
using NUnit.Framework;
using static HuaweiCloud.GaussDB.Tests.TestUtil;

namespace HuaweiCloud.GaussDB.Tests;

//todo: 当前测试用例中大量使用到COPY和Reader，适配GaussDB效果不好重构需要重点关注
public class CopyTests(MultiplexingMode multiplexingMode) : MultiplexingTestBase(multiplexingMode)
{
    const int FileHasOidsFlag = 1 << 16;
    const int FileHasEncodingFlag = 1 << 15;

    #region Issue 2257

    [Test, Description("Reproduce #2257")]
    public async Task Issue2257()
    {
        await using var conn = await OpenConnectionAsync();
        var table1 = await GetTempTableName(conn);
        var table2 = await GetTempTableName(conn);

        const int rowCount = 1000000;
        using (var cmd = conn.CreateCommand())
        {
            cmd.CommandText = $"CREATE TABLE {table1} AS SELECT * FROM generate_series(1, {rowCount}) id";
            await cmd.ExecuteNonQueryAsync();
            cmd.CommandText = $"ALTER TABLE {table1} ADD CONSTRAINT {table1}_pk PRIMARY KEY (id)";
            await cmd.ExecuteNonQueryAsync();
            cmd.CommandText = $"CREATE TABLE {table2} (master_id integer NOT NULL REFERENCES {table1} (id))";
            await cmd.ExecuteNonQueryAsync();
        }

        await using var writer = conn.BeginBinaryImport($"COPY {table2} FROM STDIN BINARY");
        writer.Timeout = TimeSpan.FromMilliseconds(3);
        var e = Assert.Throws<GaussDBException>(() =>
        {
            for (var i = 1; i <= rowCount; ++i)
            {
                writer.StartRow();
                writer.Write(i);
            }

            writer.Complete();
        })!;
        Assert.That(e.InnerException, Is.TypeOf<TimeoutException>());
    }

    #endregion

    #region Raw

    [Test, Description("Exports data in binary format (raw mode) and then loads it back in")]
    public async Task Raw_binary_roundtrip([Values(false, true)] bool async)
    {
        await using var conn = await OpenConnectionAsync();
        //var iterations = Conn.BufferSize / 10 + 100;
        //var iterations = Conn.BufferSize / 10 - 100;
        const int iterations = 500;

        var table = await GetTempTableName(conn);
        await conn.ExecuteNonQueryAsync($@"CREATE TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER)");
        await using (var tx = await conn.BeginTransactionAsync())
        {

            // Preload some data into the table
            await using (var cmd =
                   new GaussDBCommand($"INSERT INTO {table} (field_text, field_int4) VALUES (@p1, @p2)", conn))
            {
                cmd.Parameters.AddWithValue("p1", GaussDBDbType.Text, "HELLO");
                cmd.Parameters.AddWithValue("p2", GaussDBDbType.Integer, 8);
                for (var i = 0; i < iterations; i++)
                {
                    await cmd.ExecuteNonQueryAsync();
                }
            }

            await tx.CommitAsync();
        }

        var data = new byte[10000];
        var len = 0;
        await using (var outStream = async
                   ? await conn.BeginRawBinaryCopyAsync($"COPY {table} (field_text, field_int4) TO STDIN BINARY")
                   : conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) TO STDIN BINARY"))
        {
            StateAssertions(conn);

            while (true)
            {
                var read = outStream.Read(data, len, data.Length - len);
                if (read == 0)
                    break;
                len += read;
            }

            Assert.That(len, Is.GreaterThan(conn.Settings.ReadBufferSize) & Is.LessThan(data.Length));
        }

        await conn.ExecuteNonQueryAsync($"TRUNCATE {table}");

        await using (var inStream = async
                   ? await conn.BeginRawBinaryCopyAsync($"COPY {table} (field_text, field_int4) FROM STDIN BINARY")
                   : conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) FROM STDIN BINARY"))
        {
            StateAssertions(conn);

            inStream.Write(data, 0, len);
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(iterations));
    }

    [Test, Description("Disposes a raw binary stream in the middle of an export")]
    public async Task Dispose_in_middle_of_raw_binary_export()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);
        await conn.ExecuteNonQueryAsync($@"
CREATE TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER);
INSERT INTO {table} (field_text, field_int4) VALUES ('HELLO', 8)");

        var data = new byte[3];
        await using (var inStream = await conn.BeginRawBinaryCopyAsync($"COPY {table} (field_text, field_int4) TO STDIN BINARY"))
        {
            // Read some bytes
            var len = inStream.Read(data, 0, data.Length);
            Assert.That(len, Is.EqualTo(data.Length));
        }
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, Description("Disposes a raw binary stream in the middle of an import")]
    public async Task Dispose_in_middle_of_raw_binary_import()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);
        await conn.ExecuteNonQueryAsync($@"CREATE TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER)");

        var inStream = conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) FROM STDIN BINARY");
        inStream.Write(GaussDBRawCopyStream.BinarySignature, 0, GaussDBRawCopyStream.BinarySignature.Length);
        Assert.That(() => inStream.Dispose(), Throws.Exception
            .TypeOf<PostgresException>()
            .With.Property(nameof(PostgresException.SqlState)).EqualTo(PostgresErrorCodes.BadCopyFileFormat)
        );
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, Description("Cancels a binary write")]
    public async Task Cancel_raw_binary_import()
    {
        using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);
        await conn.ExecuteNonQueryAsync($@"CREATE TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER)");
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var garbage = new byte[] {1, 2, 3, 4};
            using (var s = conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) FROM STDIN BINARY"))
            {
                s.Write(garbage, 0, garbage.Length);
                s.Cancel();
            }
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(0));
    }

    [Test]
    public async Task Import_large_value_raw()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");

        var data = new byte[conn.Settings.WriteBufferSize + 10];
        var dump = new byte[conn.Settings.WriteBufferSize + 200];
        var len = 0;

        // Insert a blob with a regular insert
        using (var cmd = new GaussDBCommand($"INSERT INTO {table} (blob) VALUES (@p)", conn))
        {
            cmd.Parameters.AddWithValue("p", data);
            await cmd.ExecuteNonQueryAsync();
        }

        // Raw dump out
        using (var outStream = conn.BeginRawBinaryCopy($"COPY {table} (blob) TO STDIN BINARY"))
        {
            while (true)
            {
                var read = outStream.Read(dump, len, dump.Length - len);
                if (read == 0)
                    break;
                len += read;
            }
            Assert.That(len < dump.Length);
        }

        await conn.ExecuteNonQueryAsync($"TRUNCATE {table}");

        // And raw dump back in
        using (var inStream = conn.BeginRawBinaryCopy($"COPY {table} (blob) FROM STDIN BINARY"))
        {
            inStream.Write(dump, 0, len);
        }
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_table_definition_raw_binary_copy()
    {
        using var conn = await OpenConnectionAsync();
        Assert.Throws<PostgresException>(() => conn.BeginRawBinaryCopy("COPY table_is_not_exist (blob) TO STDOUT BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));

        Assert.Throws<PostgresException>(() => conn.BeginRawBinaryCopy("COPY table_is_not_exist (blob) FROM STDIN BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_format_raw_binary_copy()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using (var conn = await OpenConnectionAsync())
        {
            var table = await CreateTempTable(conn, "blob BYTEA");
            Assert.Throws<ArgumentException>(() => conn.BeginRawBinaryCopy($"COPY {table} (blob) TO STDOUT"));
            Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
        }

        using (var conn = await OpenConnectionAsync())
        {
            var table = await CreateTempTable(conn, "blob BYTEA");
            Assert.Throws<ArgumentException>(() => conn.BeginRawBinaryCopy($"COPY {table} (blob) FROM STDIN"));
            Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
        }
    }

    #endregion

    #region Binary

    //[Test, Description("Roundtrips some data")]
    public async Task Binary_roundtrip([Values(false, true)] bool async)
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT");

        var longString = new StringBuilder(conn.Settings.WriteBufferSize + 50).Append('a').ToString();

        await using (var writer = async
                   ? await conn.BeginBinaryImportAsync($"COPY {table} (field_text, field_int2) FROM STDIN BINARY")
                   : conn.BeginBinaryImport($"COPY {table} (field_text, field_int2) FROM STDIN BINARY"))
        {
            StateAssertions(conn);

            writer.StartRow();
            writer.Write("Hello");
            writer.Write((short)8, GaussDBDbType.Smallint);

            writer.WriteRow("Something", (short)9);

            writer.StartRow();
            writer.Write(longString, "text");
            writer.WriteNull();

            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(3));
        }

        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));

        await using (var reader = async
                   ? await conn.BeginBinaryExportAsync($"COPY {table} (field_text, field_int2) TO STDIN BINARY")
                   : conn.BeginBinaryExport($"COPY {table} (field_text, field_int2) TO STDIN BINARY"))
        {
            StateAssertions(conn);

            Assert.That(reader.StartRow(), Is.EqualTo(2));
            Assert.That(reader.Read<string>(), Is.EqualTo("Hello"));
            Assert.That(reader.Read<int>(GaussDBDbType.Smallint), Is.EqualTo(8));

            Assert.That(reader.StartRow(), Is.EqualTo(2));
            Assert.That(reader.IsNull, Is.False);
            Assert.That(reader.Read<string>(), Is.EqualTo("Something"));
            reader.Skip();

            Assert.That(reader.StartRow(), Is.EqualTo(2));
            Assert.That(reader.Read<string>(), Is.EqualTo(longString));
            Assert.That(reader.IsNull, Is.True);
            Assert.That(reader.IsNull, Is.True);
            reader.Skip();

            Assert.That(reader.StartRow(), Is.EqualTo(-1));
        }

        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test]
    public async Task Cancel_binary_import()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
        await using (var tx = await conn.BeginTransactionAsync())
        {
            using (var writer = conn.BeginBinaryImport($"COPY {table} (field_text, field_int4) FROM STDIN BINARY"))
            {
                writer.StartRow();
                writer.Write("Hello");
                writer.Write(8);
                // No commit should rollback
            }
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(0));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/657")]
    public async Task Import_bytea()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field BYTEA");

        var data = new byte[] {1, 5, 8};

        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(data, GaussDBDbType.Bytea);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table}"), Is.EqualTo(data));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/4693")]
    public async Task Import_numeric()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field NUMERIC(1000)");

        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (field) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(new BigInteger(1234), GaussDBDbType.Numeric);
            await writer.StartRowAsync();
            await writer.WriteAsync(new BigInteger(5678), GaussDBDbType.Numeric);

            var rowsWritten = await writer.CompleteAsync();
            Assert.That(rowsWritten, Is.EqualTo(2));
        }

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"SELECT field FROM {table}";
        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.IsTrue(await reader.ReadAsync());
        Assert.That(reader.GetValue(0), Is.EqualTo(1234m));
        Assert.IsTrue(await reader.ReadAsync());
        Assert.That(reader.GetValue(0), Is.EqualTo(5678m));
    }

    [Test]
    public async Task Import_string_array()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field TEXT[]");

        var data = new[] {"foo", "a", "bar"};
        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(data, GaussDBDbType.Array | GaussDBDbType.Text);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table}"), Is.EqualTo(data));
    }

    [Test]
    public async Task Import_DBNull_then_other_object()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field TEXT");

        object data = "foo";
        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write((object?)DBNull.Value);
            writer.StartRow();
            writer.Write(data);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(2));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table} OFFSET 1"), Is.EqualTo(data));
    }

    [Test]
    public async Task Import_reused_instance_mapping_info_identical_or_throws()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field int4");

        var data = 8;
        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(data, GaussDBDbType.Integer);
            writer.StartRow();
            Assert.Throws(Is.TypeOf<InvalidOperationException>().With.Property("Message").StartsWith("Write for column 0 resolves to a different PostgreSQL type"),
                () => writer.Write(data, "int2"));
            // Should be recoverable by using the same type again.
            writer.Write(data, "int4");
            writer.Complete();
        }
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/816")]
    public async Task Import_string_with_buffer_length()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field TEXT");

        var data = new string('a', conn.Settings.WriteBufferSize);
        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(data, GaussDBDbType.Text);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table}"), Is.EqualTo(data));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/662")]
    public async Task Import_direct_buffer()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");

        using var writer = conn.BeginBinaryImport($"COPY {table} (blob) FROM STDIN BINARY");
        // Big value - triggers use of the direct write optimization
        var data = new byte[conn.Settings.WriteBufferSize + 10];

        writer.StartRow();
        writer.Write(data);
        writer.StartRow();
        writer.Write(data);
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/5330")]
    public async Task Import_object_null()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field TEXT[]");

        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write<object?>(null, GaussDBDbType.Boolean);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table}"), Is.EqualTo(DBNull.Value));
    }

    static readonly TestCaseData[] DBNullValues =
    [
        new TestCaseData(DBNull.Value).SetName("DBNull.Value"),
        new TestCaseData(null).SetName("null")
    ];

    [Test, TestCaseSource(nameof(DBNullValues))]
    public async Task Import_dbnull(DBNull? value)
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field TEXT[]");

        await using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(value, GaussDBDbType.Boolean);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT field FROM {table}"), Is.EqualTo(DBNull.Value));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_table_definition_binary_import()
    {
        using var conn = await OpenConnectionAsync();
        // Connection should be kept alive after PostgresException was triggered
        Assert.Throws<PostgresException>(() => conn.BeginBinaryImport("COPY table_is_not_exist (blob) FROM STDIN BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_format_binary_import()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");
        Assert.Throws<ArgumentException>(() => conn.BeginBinaryImport($"COPY {table} (blob) FROM STDIN"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_table_definition_binary_export()
    {
        using var conn = await OpenConnectionAsync();
        // Connection should be kept alive after PostgresException was triggered
        Assert.Throws<PostgresException>(() => conn.BeginBinaryExport("COPY table_is_not_exist (blob) TO STDOUT BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test]
    // Protocol-level regression for GaussDB/openGauss binary COPY headers that set file_has_encoding.
    // The 2-byte extension payload models the file encoding marker carried in the header extension;
    // the exporter must consume it as opaque metadata and begin typed decoding at the first row field.
    public async Task Exporter_skips_header_extension_and_reads_first_field_correctly()
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT 1::int4) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 1);
        WriteCopyData(server, BuildHeaderAndSingleRowPayload(
            flags: FileHasEncodingFlag,
            extensionPayload: [0, 7],
            rowFields: [Int32ToBigEndianBytes(1)]));
        WriteCopyData(server, BuildTrailerPayload());
        WriteCopyDone(server);
        server.WriteCommandComplete("COPY 1");
        server.WriteReadyForQuery();
        await server.FlushAsync();

        await using var exporter = await exportTask;

        Assert.That(exporter.StartRow(), Is.EqualTo(1));
        Assert.That(exporter.Read<int>(), Is.EqualTo(1));
        Assert.That(exporter.StartRow(), Is.EqualTo(-1));
    }

    [Test]
    // Verifies row-boundary handling when the last row and the standard Int16 -1 binary trailer share
    // a CopyData payload. The header also carries the encoding extension so this covers the combined
    // alignment path seen in GaussDB-compatible servers.
    public async Task Exporter_reads_trailer_from_same_copy_data_message()
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT 1::int4) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 1);
        WriteCopyData(server, Concat(
            BuildHeaderAndSingleRowPayload(
                flags: FileHasEncodingFlag,
                extensionPayload: [0, 7],
                rowFields: [Int32ToBigEndianBytes(1)]),
            BuildTrailerPayload()));
        WriteCopyDone(server);
        server.WriteCommandComplete("COPY 1");
        server.WriteReadyForQuery();
        await server.FlushAsync();

        await using var exporter = await exportTask;

        Assert.That(exporter.StartRow(), Is.EqualTo(1));
        Assert.That(exporter.Read<int>(), Is.EqualTo(1));
        Assert.That(exporter.StartRow(), Is.EqualTo(-1));
    }

    [Test]
    // Verifies that unsupported OID mode is rejected up front rather than partially reading the stream.
    public async Task Exporter_throws_on_oid_copy_flags()
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT 7::int4) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 1);
        WriteCopyData(server, BuildHeaderOnlyPayload(flags: FileHasOidsFlag, extensionPayload: []));
        await server.FlushAsync();

        Assert.That(async () => await exportTask, Throws.Exception.TypeOf<NotSupportedException>());
    }

    [Test]
    // Verifies that unrecognized COPY flags are rejected before any row decoding begins.
    public async Task Exporter_throws_on_unknown_copy_flags()
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT 1::int4) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 1);
        WriteCopyData(server, BuildHeaderOnlyPayload(flags: 1 << 14, extensionPayload: []));
        await server.FlushAsync();

        Assert.That(async () => await exportTask, Throws.Exception.TypeOf<NotSupportedException>());
    }

    [Test]
    // Regression test for the issue #30 error ("The read on this field has not consumed all of its
    // bytes (pos: 4, ...)"): servers may split the binary COPY data stream across CopyData messages
    // at arbitrary offsets, including in the middle of a row or of a single field. Field reads must
    // transparently consume subsequent CopyData headers instead of decoding them as row data, and
    // the loop must terminate cleanly on the binary trailer. Also covers the GaussDB file_has_encoding
    // header extension combined with mid-field message splits.
    // Chunk sizes stay below the mock write buffer capacity (8KB): a single CopyData message larger
    // than that cannot be written by the mock in one piece.
    public async Task Exporter_reads_rows_split_across_copy_data_messages([Values(1, 4096)] int chunkSize)
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT * FROM t) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 2);

        var payload = BuildHeaderAndRowsPayload(
            flags: FileHasEncodingFlag,
            extensionPayload: [0, 7],
            rowsFields:
            [
                [Int32ToBigEndianBytes(1), Encoding.UTF8.GetBytes(new string('x', 50000))],
                [Int32ToBigEndianBytes(2), Encoding.UTF8.GetBytes(new string('y', 131110))],
                [Int32ToBigEndianBytes(3), Encoding.UTF8.GetBytes(new string('z', 7))],
            ],
            trailer: true);

        foreach (var chunk in SplitIntoChunks(payload, chunkSize))
        {
            // The mock write buffer is small; flush periodically so large chunked payloads
            // don't overflow it (WriteBytes asserts against WriteSpaceLeft).
            if (server.WriteBuffer.WriteSpaceLeft < chunk.Length + 16)
                await server.FlushAsync();
            WriteCopyData(server, chunk);
        }
        await server.FlushAsync();
        WriteCopyDone(server);
        server.WriteCommandComplete("COPY 3");
        server.WriteReadyForQuery();
        await server.FlushAsync();

        await using var exporter = await exportTask;

        var rowCount = 0;
        while ((await exporter.StartRowAsync()) > 0)
        {
            var id = await exporter.ReadAsync<int>();
            var note = await exporter.ReadAsync<string>();
            Assert.That(id, Is.EqualTo(rowCount + 1));
            Assert.That(note.Length, Is.EqualTo(rowCount switch
            {
                0 => 50000,
                1 => 131110,
                _ => 7,
            }));
            rowCount++;
        }
        Assert.That(rowCount, Is.EqualTo(3));
    }

    [Test]
    // Same split-across-messages scenario with a plain PostgreSQL header (no file_has_encoding flag
    // and no header extension), verifying the boundary handling is independent of the header shape.
    public async Task Exporter_reads_rows_split_across_copy_data_messages_without_header_extension()
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        const string copyCommand = "COPY (SELECT * FROM t) TO STDOUT BINARY";
        var exportTask = conn.BeginBinaryExportAsync(copyCommand);

        await server.ExpectSimpleQuery(copyCommand);
        WriteCopyOutResponse(server, numColumns: 2);

        var payload = BuildHeaderAndRowsPayload(
            flags: 0,
            extensionPayload: [],
            rowsFields:
            [
                [Int32ToBigEndianBytes(1), Encoding.UTF8.GetBytes(new string('a', 9000))],
                [Int32ToBigEndianBytes(2), Encoding.UTF8.GetBytes(new string('b', 9000))],
            ],
            trailer: true);

        foreach (var chunk in SplitIntoChunks(payload, 1024))
        {
            if (server.WriteBuffer.WriteSpaceLeft < chunk.Length + 16)
                await server.FlushAsync();
            WriteCopyData(server, chunk);
        }
        await server.FlushAsync();
        WriteCopyDone(server);
        server.WriteCommandComplete("COPY 2");
        server.WriteReadyForQuery();
        await server.FlushAsync();

        await using var exporter = await exportTask;

        var rowCount = 0;
        while ((await exporter.StartRowAsync()) > 0)
        {
            var id = await exporter.ReadAsync<int>();
            var note = await exporter.ReadAsync<string>();
            Assert.That(id, Is.EqualTo(rowCount + 1));
            Assert.That(note.Length, Is.EqualTo(9000));
            rowCount++;
        }
        Assert.That(rowCount, Is.EqualTo(2));
    }

    [Test]
    // Real end-to-end compatibility coverage on GaussDB rather than PgServerMock. This validates that
    // the driver can import and then export multiple rows across normal values, nulls, bytea payloads,
    // and a large text value while preserving a stable export order.
    public async Task Binary_roundtrip_no_oids_real_compatibility()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "id INT4, note TEXT, payload BYTEA");
        var longNote = new string('x', conn.Settings.WriteBufferSize + 50);
        var payload1 = new byte[] { 1, 2, 3 };
        var payload3 = new byte[] { 9, 8, 7, 6, 5, 4 };

        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (id, note, payload) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(7);
            await writer.WriteAsync("alpha");
            await writer.WriteAsync(payload1, GaussDBDbType.Bytea);

            await writer.StartRowAsync();
            await writer.WriteAsync(8);
            writer.WriteNull();
            writer.WriteNull();

            await writer.StartRowAsync();
            await writer.WriteAsync(9);
            await writer.WriteAsync(longNote);
            await writer.WriteAsync(payload3, GaussDBDbType.Bytea);

            Assert.That(await writer.CompleteAsync(), Is.EqualTo(3));
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(3));

        await using var exporter = await conn.BeginBinaryExportAsync($"COPY (SELECT id, note, payload FROM {table} ORDER BY id) TO STDOUT BINARY");
        Assert.That(await exporter.StartRowAsync(), Is.EqualTo(3));
        Assert.That(exporter.Read<int>(), Is.EqualTo(7));
        Assert.That(exporter.Read<string>(), Is.EqualTo("alpha"));
        Assert.That(exporter.Read<byte[]>(GaussDBDbType.Bytea), Is.EqualTo(payload1));

        Assert.That(await exporter.StartRowAsync(), Is.EqualTo(3));
        Assert.That(exporter.Read<int>(), Is.EqualTo(8));
        Assert.That(exporter.IsNull, Is.True);
        exporter.Skip();
        Assert.That(exporter.IsNull, Is.True);
        exporter.Skip();

        Assert.That(await exporter.StartRowAsync(), Is.EqualTo(3));
        Assert.That(exporter.Read<int>(), Is.EqualTo(9));
        Assert.That(exporter.Read<string>(), Is.EqualTo(longNote));
        Assert.That(exporter.Read<byte[]>(GaussDBDbType.Bytea), Is.EqualTo(payload3));

        Assert.That(await exporter.StartRowAsync(), Is.EqualTo(-1));
    }

    //[Test, IssueLink("https://github.com/npgsql/npgsql/issues/5457")]
    public async Task MixedOperations()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();

        using var reader = conn.BeginBinaryExport("""
            COPY (values ('foo', 1), ('bar', null), (null, 2)) TO STDOUT BINARY
            """);
        while(reader.StartRow() != -1)
        {
            string? col1 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col1 = reader.Read<string>();
            int? col2 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col2 = reader.Read<int>();
        }
    }

    //[Test]
    public async Task ReadMoreColumnsThanExist()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();

        using var reader = conn.BeginBinaryExport("""
            COPY (values ('foo', 1), ('bar', null), (null, 2)) TO STDOUT BINARY
            """);
        while(reader.StartRow() != -1)
        {
            string? col1 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col1 = reader.Read<string>();
            int? col2 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col2 = reader.Read<int>();

            Assert.Throws<InvalidOperationException>(() => _ = reader.IsNull);
        }
    }

   // [Test]
    public async Task ReadZeroSizedColumns()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();

        using var reader = conn.BeginBinaryExport("""
            COPY (values (1, '', ''), (2, null, ''), (3, '', null)) TO STDOUT BINARY
            """);
        while(reader.StartRow() != -1)
        {
            int? col1 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col1 = reader.Read<int>();

            string? col2 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col2 = reader.Read<string>();

            string? col3 = null;
            if (reader.IsNull)
                reader.Skip();
            else
                col3 = reader.Read<string>();
        }
    }

    //[Test]
    public async Task ReadConverterResolverType()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();

        using (var reader = conn.BeginBinaryExport("""
                   COPY (values (NOW()), (NULL)) TO STDOUT BINARY
                   """))
        {
            while (reader.StartRow() != -1)
            {
                DateTime? col1 = null;
                if (reader.IsNull)
                    reader.Skip();
                else
                    col1 = reader.Read<DateTime>();
            }
        }

        using (var reader = conn.BeginBinaryExport("""
                   COPY (values (NOW()), (NULL)) TO STDOUT BINARY
                   """))
        {
            while (reader.StartRow() != -1)
            {
                DateTimeOffset? col1 = null;
                if (reader.IsNull)
                    reader.Skip();
                else
                    col1 = reader.Read<DateTimeOffset>();
            }
        }
    }

    //[Test]
    public async Task StreamingRead()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();

        var str = new string('a', PgReader.MaxPreparedTextReaderSize + 1);
        var reader = conn.BeginBinaryExport($"""COPY (values ('{str}')) TO STDOUT BINARY""");
        while (reader.StartRow() != -1)
        {
            using var _ = reader.Read<TextReader>(GaussDBDbType.Text);
        }
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_format_binary_export()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");
        Assert.Throws<ArgumentException>(() => conn.BeginBinaryExport($"COPY {table} (blob) TO STDOUT"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    [Test, NonParallelizable, IssueLink("https://github.com/npgsql/npgsql/issues/661")]
    [Ignore("Unreliable")]
    public async Task Unexpected_exception_binary_import()
    {
        if (IsMultiplexing)
            return;

        // Use a private data source since we terminate the connection below (affects database state)
        await using var dataSource = CreateDataSource();
        await using var conn = await dataSource.OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");

        var data = new byte[conn.Settings.WriteBufferSize + 10];

        var writer = conn.BeginBinaryImport($"COPY {table} (blob) FROM STDIN BINARY");

        using (var conn2 = await OpenConnectionAsync())
            conn2.ExecuteNonQuery($"SELECT pg_terminate_backend({conn.ProcessID})");

        Thread.Sleep(50);
        Assert.That(() =>
        {
            writer.StartRow();
            writer.Write(data);
            writer.Dispose();
        }, Throws.Exception.TypeOf<IOException>());
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/657")]
    [Explicit]
    public async Task Import_bytea_massive()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field BYTEA");

        const int iterations = 10000;
        var data = new byte[1024*1024];

        using (var writer = conn.BeginBinaryImport($"COPY {table} (field) FROM STDIN BINARY"))
        {
            for (var i = 0; i < iterations; i++)
            {
                if (i%100 == 0)
                    Console.WriteLine("Iteration " + i);
                writer.StartRow();
                writer.Write(data, GaussDBDbType.Bytea);
            }
        }

        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(iterations));
    }

    //[Test]
    public async Task Export_long_string()
    {
        const int iterations = 100;
        await using var conn = await OpenConnectionAsync();
        var len = conn.Settings.WriteBufferSize;
        var table = await CreateTempTable(conn, "foo1 TEXT, foo2 TEXT, foo3 TEXT, foo4 TEXT, foo5 TEXT");
        await using (var cmd = new GaussDBCommand($"INSERT INTO {table} VALUES (@p, @p, @p, @p, @p)", conn))
        {
            cmd.Parameters.AddWithValue("p", new string('x', len));
            for (var i = 0; i < iterations; i++)
                await cmd.ExecuteNonQueryAsync();
        }

        await using (var reader = await conn.BeginBinaryExportAsync($"COPY {table} (foo1, foo2, foo3, foo4, foo5) TO STDIN BINARY"))
        {
            int row, col = 0;
            for (row = 0; row < iterations; row++)
            {
                var result = await reader.StartRowAsync();
                Assert.That(result, Is.EqualTo(5));
                for (col = 0; col < 5; col++)
                {
                    var str = reader.Read<string>();
                    Assert.That(str.Length, Is.EqualTo(len));
                    Assert.True(str.AsSpan().IndexOfAnyExcept('x') is -1);
                }
            }
            Assert.That(row, Is.EqualTo(100));
            Assert.That(col, Is.EqualTo(5));
        }
    }

    //[Test, IssueLink("https://github.com/npgsql/npgsql/issues/1134")]
    public async Task Read_bit_string()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);

        await conn.ExecuteNonQueryAsync($@"
CREATE TABLE {table} (bits BIT(11), bitvector BIT(11), bitarray BIT(3)[]);
INSERT INTO {table} (bits, bitvector, bitarray) VALUES (B'00000001101', B'00000001101', ARRAY[B'101', B'111'])");

        await using var reader = await conn.BeginBinaryExportAsync($"COPY {table} (bits, bitvector, bitarray) TO STDIN BINARY");
        await reader.StartRowAsync();
        Assert.That(await reader.ReadAsync<BitArray>(), Is.EqualTo(new BitArray([false, false, false, false, false, false, false, true, true, false, true
        ])));
        Assert.That(await reader.ReadAsync<BitVector32>(), Is.EqualTo(new BitVector32(0b00000001101000000000000000000000)));
        Assert.That(await reader.ReadAsync<BitArray[]>(), Is.EqualTo(new[]
        {
            new BitArray([true, false, true]),
            new BitArray([true, true, true])
        }));
    }

    //[Test]
    public async Task Array()
    {
        var expected = new[] { 8 };

        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "arr INTEGER[]");
        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (arr) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(expected);
            var rowsWritten = await writer.CompleteAsync();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        await using (var reader = await conn.BeginBinaryExportAsync($"COPY {table} (arr) TO STDIN BINARY"))
        {
            await reader.StartRowAsync();
            var result = reader.Read<int[]>();
            Assert.That(result, Is.EqualTo(expected));
        }
    }

    //todo: 一直超时
    //[Test]
    public async Task Enum()
    {
        await using var adminConnection = await OpenConnectionAsync();
        var type = await GetTempTypeName(adminConnection);
        await adminConnection.ExecuteNonQueryAsync($"CREATE TYPE {type} AS ENUM ('sad', 'ok', 'happy')");

        var dataSourceBuilder = CreateDataSourceBuilder();
        dataSourceBuilder.MapEnum<Mood>(type);
        await using var dataSource = dataSourceBuilder.Build();
        await using var connection = await dataSource.OpenConnectionAsync();

        var table = await CreateTempTable(connection, $"mymood {type}, mymoodarr {type}[]");

        await using (var writer = await connection.BeginBinaryImportAsync($"COPY {table} (mymood, mymoodarr) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(Mood.Happy);
            await writer.WriteAsync(new[] { Mood.Happy });
            var rowsWritten = await writer.CompleteAsync();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }

        await using (var reader = await connection.BeginBinaryExportAsync($"COPY {table} (mymood, mymoodarr) TO STDIN BINARY"))
        {
            await reader.StartRowAsync();
            Assert.That(reader.Read<Mood>(), Is.EqualTo(Mood.Happy));
            Assert.That(reader.Read<Mood[]>(), Is.EqualTo(new[] { Mood.Happy }));
        }
    }

    enum Mood { Sad, Ok, Happy };

    //[Test]
    public async Task Read_null_as_nullable()
    {
        await using var connection = await OpenConnectionAsync();
        await using var exporter = await connection.BeginBinaryExportAsync("COPY (SELECT 1) TO STDOUT BINARY");

        await exporter.StartRowAsync();
        var result = exporter.Read<int?>();
        Assert.That(exporter.Read<int?>(), Is.Null);
    }

    //[Test]
    public async Task Read_null_as_non_nullable_throws()
    {
        await using var connection = await OpenConnectionAsync();
        await using var exporter = await connection.BeginBinaryExportAsync("COPY (SELECT NULL::int) TO STDOUT BINARY");

        await exporter.StartRowAsync();

        Assert.Throws<InvalidCastException>(() => exporter.Read<int>());
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/1440")]
    public async Task Error_during_import()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT UNIQUE");
        var writer = conn.BeginBinaryImport($"COPY {table} (foo) FROM STDIN BINARY");
        writer.StartRow();
        writer.Write(8);
        writer.StartRow();
        writer.Write(8);
        Assert.That(() => writer.Complete(), Throws.Exception
            .TypeOf<PostgresException>()
            .With.Property(nameof(PostgresException.SqlState)).EqualTo(PostgresErrorCodes.UniqueViolation));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test]
    public async Task Import_cannot_write_after_commit()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT");
        try
        {
            using var writer = conn.BeginBinaryImport($"COPY {table} (foo) FROM STDIN BINARY");
            writer.StartRow();
            writer.Write(8);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
            writer.StartRow();
            Assert.Fail("StartRow should have thrown");
        }
        catch (InvalidOperationException)
        {
            Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(1));
        }
    }

    [Test]
    public async Task Import_commit_in_middle_of_row()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT, bar TEXT");

        try
        {
            using var writer = conn.BeginBinaryImport($"COPY {table} (foo, bar) FROM STDIN BINARY");
            writer.StartRow();
            writer.Write(8);
            writer.Write("hello");
            writer.StartRow();
            writer.Write(9);
            writer.Complete();
            Assert.Fail("Commit should have thrown");
        }
        catch (InvalidOperationException)
        {
            Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(0));
        }
    }

    [Test]
    public async Task Import_exception_does_not_commit()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT");

        try
        {
            using var writer = conn.BeginBinaryImport($"COPY {table} (foo) FROM STDIN BINARY");
            writer.StartRow();
            writer.Write(8);
            throw new Exception("FOO");
        }
        catch (Exception e) when (e.Message == "FOO")
        {
            Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.Zero);
        }
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2347")]
    public async Task Write_column_out_of_bounds_throws()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 INTEGER");

        await using var writer = await conn.BeginBinaryImportAsync($"COPY {table} (field_text, field_int2) FROM STDIN BINARY");
        StateAssertions(conn);

        await writer.StartRowAsync();
        await writer.WriteAsync("Hello");
        await writer.WriteAsync(8, GaussDBDbType.Smallint);

        Assert.Throws<InvalidOperationException>(() => writer.Write("I should not be here"));

        await writer.StartRowAsync();
        await writer.WriteAsync("Hello");
        await writer.WriteAsync(8, GaussDBDbType.Smallint);

        Assert.Throws<InvalidOperationException>(() => writer.Write("I should not be here", GaussDBDbType.Text));

        await writer.StartRowAsync();
        await writer.WriteAsync("Hello");
        await writer.WriteAsync(8, GaussDBDbType.Smallint);

        Assert.Throws<InvalidOperationException>(() => writer.Write("I should not be here", "text"));
        Assert.Throws<InvalidOperationException>(() => writer.WriteRow("Hello", 8, "I should not be here"));
    }

    [Test]
    public async Task Cancel_raw_binary_export_when_not_consumed_and_then_Dispose()
    {
        await using var conn = await OpenConnectionAsync();
        await using (var tx = await conn.BeginTransactionAsync())
        {
            // This must be large enough to cause Postgres to queue up CopyData messages.
            var stream = conn.BeginRawBinaryCopy("COPY (select md5(random()::text) as id from generate_series(1, 100000)) TO STDOUT BINARY");
            var buffer = new byte[32];
            await stream.ReadExactlyAsync(buffer, 0, buffer.Length);
            stream.Cancel();
            Assert.DoesNotThrowAsync(async () => await stream.DisposeAsync());
        }
        Assert.That(async () => await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1), "The connection is still OK");
    }

    //[Test]
    public async Task Cancel_binary_export_when_not_consumed_and_then_Dispose()
    {
        await using var conn = await OpenConnectionAsync();
        await using (var tx = await conn.BeginTransactionAsync())
        {
            // This must be large enough to cause Postgres to queue up CopyData messages.
            var exporter = await conn.BeginBinaryExportAsync("COPY (select md5(random()::text) as id from generate_series(1, 100000)) TO STDOUT BINARY");
            await exporter.StartRowAsync();
            await exporter.ReadAsync<string>();
            await exporter.CancelAsync();
            Assert.DoesNotThrowAsync(async () => await exporter.DisposeAsync());
        }
        Assert.That(async () => await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1), "The connection is still OK");
    }

    //[Test]
    [IssueLink("https://github.com/npgsql/npgsql/issues/5110")]
    public async Task Binary_copy_read_char_column()
    {
        await using var conn = await OpenConnectionAsync();
        var tableName = await CreateTempTable(conn, "id serial, value char");

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"INSERT INTO {tableName}(value) VALUES ('d'), ('s')";
        await cmd.ExecuteNonQueryAsync();

        await using var export = await conn.BeginBinaryExportAsync($"COPY {tableName}(id, value) TO STDOUT BINARY");
        while (await export.StartRowAsync() != -1)
        {
            var id = export.Read<int>();
            var value = export.Read<char>();
        }
    }

    #endregion

    #region Text

    [Test]
    public async Task Text_import([Values(false, true)] bool async)
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
        const string line = "HELLO\t1\n";

        // Short write
        var writer = async
            ? await conn.BeginTextImportAsync($"COPY {table} (field_text, field_int4) FROM STDIN")
            : conn.BeginTextImport($"COPY {table} (field_text, field_int4) FROM STDIN");
        StateAssertions(conn);
        writer.Write(line);
        writer.Dispose();
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table} WHERE field_int4=1"), Is.EqualTo(1));
        Assert.That(() => writer.Write(line), Throws.Exception.TypeOf<ObjectDisposedException>());
        await conn.ExecuteNonQueryAsync($"TRUNCATE {table}");

        // Long (multi-buffer) write
        var iterations = GaussDBWriteBuffer.MinimumSize/line.Length + 100;
        writer = async
            ? await conn.BeginTextImportAsync($"COPY {table} (field_text, field_int4) FROM STDIN")
            : conn.BeginTextImport($"COPY {table} (field_text, field_int4) FROM STDIN");
        for (var i = 0; i < iterations; i++)
            writer.Write(line);
        writer.Dispose();
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table} WHERE field_int4=1"), Is.EqualTo(iterations));
    }

    //[Test]
    public async Task Cancel_text_import()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var writer = (GaussDBCopyTextWriter)conn.BeginTextImport($"COPY {table} (field_text, field_int4) FROM STDIN BINARY");
            writer.Write("HELLO\t1\n");
            writer.Cancel();
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(0));
    }

    //[Test]
    public async Task Text_import_empty()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");

        await using (await conn.BeginTextImportAsync($"COPY {table} (field_text, field_int4) FROM STDIN"))
        {
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(0));
    }

    [Test]
    public async Task Text_export([Values(false, true)] bool async)
    {
        await using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);

        await conn.ExecuteNonQueryAsync($@"
CREATE  TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER);
INSERT INTO {table} (field_text, field_int4) VALUES ('HELLO', 1)");

        var chars = new char[30];

        // Short read
        var reader = async
            ? await conn.BeginTextExportAsync($"COPY {table} (field_text, field_int4) TO STDIN")
            : conn.BeginTextExport($"COPY {table} (field_text, field_int4) TO STDIN");
        StateAssertions(conn);
        Assert.That(reader.Read(chars, 0, chars.Length), Is.EqualTo(8));
        Assert.That(new string(chars, 0, 8), Is.EqualTo("HELLO\t1\n"));
        Assert.That(reader.Read(chars, 0, chars.Length), Is.EqualTo(0));
        Assert.That(reader.Read(chars, 0, chars.Length), Is.EqualTo(0));
        reader.Dispose();
        Assert.That(() => reader.Read(chars, 0, chars.Length), Throws.Exception.TypeOf<ObjectDisposedException>());
        await conn.ExecuteNonQueryAsync($"TRUNCATE {table}");
    }

    [Test]
    public async Task Dispose_in_middle_of_text_export()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await GetTempTableName(conn);

        await conn.ExecuteNonQueryAsync($@"
CREATE TABLE {table} (field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER);
INSERT INTO {table} (field_text, field_int4) VALUES ('HELLO', 1)");
        var reader = conn.BeginTextExport($"COPY {table} (field_text, field_int4) TO STDIN");
        reader.Dispose();
        // Make sure the connection is still OK
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_table_definition_text_import()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        Assert.Throws<PostgresException>(() => conn.BeginTextImport("COPY table_is_not_exist (blob) FROM STDIN"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_format_text_import()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");
        Assert.Throws<Exception>(() => conn.BeginTextImport($"COPY {table} (blob) FROM STDIN BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_table_definition_text_export()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        Assert.Throws<PostgresException>(() => conn.BeginTextExport("COPY table_is_not_exist (blob) TO STDOUT"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open));
        Assert.That(await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/2330")]
    public async Task Wrong_format_text_export()
    {
        if (IsMultiplexing)
            Assert.Ignore("Multiplexing: fails");
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "blob BYTEA");
        Assert.Throws<Exception>(() => conn.BeginTextExport($"COPY {table} (blob) TO STDOUT BINARY"));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    [Test]
    public async Task Cancel_text_export_when_not_consumed_and_then_Dispose()
    {
        await using var conn = await OpenConnectionAsync();
        await using (var tx = await conn.BeginTransactionAsync())
        {
            // This must be large enough to cause Postgres to queue up CopyData messages.
            var reader = (GaussDBCopyTextReader) conn.BeginTextExport("COPY (select md5(random()::text) as id from generate_series(1, 100000)) TO STDOUT");
            var buffer = new char[32];
            await reader.ReadAsync(buffer, 0, buffer.Length);
            reader.Cancel();
            Assert.DoesNotThrow(reader.Dispose);
        }
        Assert.That(async () => await conn.ExecuteScalarAsync("SELECT 1"), Is.EqualTo(1), "The connection is still OK");
    }

    #endregion

    #region Other

    [Test, Description("Starts a transaction before a COPY, testing that prepended messages are handled well")]
    public async Task Prepended_messages()
    {
        using var conn = await OpenConnectionAsync();
        conn.BeginTransaction();
        await Text_import(async: false);
    }

    [Test]
    public async Task Undefined_table_throws()
    {
        await using var conn = await OpenConnectionAsync();
        Assert.That(() => conn.BeginBinaryImport("COPY undefined_table (field_text, field_int2) FROM STDIN BINARY"),
            Throws.Exception
                .TypeOf<PostgresException>()
                .With.Property(nameof(PostgresException.SqlState)).EqualTo(PostgresErrorCodes.UndefinedTable)
        );
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/621")]
    public async Task Close_during_copy_throws()
    {
        // TODO: Check no broken connections were returned to the pool
        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginBinaryImport($"COPY {table} (field_text, field_int4) FROM STDIN BINARY");
        }

        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginBinaryExport($"COPY {table} (field_text, field_int2) TO STDIN BINARY");
        }

        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) FROM STDIN BINARY");
        }

        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginRawBinaryCopy($"COPY {table} (field_text, field_int4) TO STDIN BINARY");
        }

        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginTextImport($"COPY {table} (field_text, field_int4) FROM STDIN");
        }

        await using (var conn = await OpenConnectionAsync()) {
            var table = await CreateTempTable(conn, "field_text TEXT, field_int2 SMALLINT, field_int4 INTEGER");
            conn.BeginTextExport($"COPY {table} (field_text, field_int4) TO STDIN");
        }
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/994")]
    public async Task Non_ascii_column_name()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "non_ascii_éè TEXT");
        using (conn.BeginBinaryImport($"COPY {table} (non_ascii_éè) FROM STDIN BINARY")) { }
    }

    [Test, IssueLink("https://stackoverflow.com/questions/37431054/08p01-insufficient-data-left-in-message-for-nullable-datetime/37431464")]
    public async Task Write_null_values()
    {
        using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo1 INT, foo2 UUID, foo3 INT, foo4 UUID");

        using (var writer = conn.BeginBinaryImport($"COPY {table} (foo1, foo2, foo3, foo4) FROM STDIN BINARY"))
        {
            writer.StartRow();
            writer.Write(DBNull.Value, GaussDBDbType.Integer);
            writer.Write<Guid?>(null, GaussDBDbType.Uuid);
            writer.Write(DBNull.Value);
            writer.Write((string?)null);
            var rowsWritten = writer.Complete();
            Assert.That(rowsWritten, Is.EqualTo(1));
        }
        using (var cmd = new GaussDBCommand($"SELECT foo1,foo2,foo3,foo4 FROM {table}", conn))
        using (var reader = await cmd.ExecuteReaderAsync())
        {
            Assert.That(reader.Read(), Is.True);
            for (var i = 0; i < reader.FieldCount; i++)
                Assert.That(reader.IsDBNull(i), Is.True);
        }
    }

    [Test]
    public async Task Write_different_types()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT, bar INT[]");

        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (foo, bar) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(3.0, GaussDBDbType.Integer);
            await writer.WriteAsync(new[] { 1, 2, 3 });
            await writer.StartRowAsync();
            await writer.WriteAsync(3, GaussDBDbType.Integer);
            await writer.WriteAsync((object)new List<int> { 4, 5, 6 });
            var rowsWritten = await writer.CompleteAsync();
            Assert.That(rowsWritten, Is.EqualTo(2));
        }
        Assert.That(await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(2));
    }

    //[Test, Description("Tests nested binding scopes in multiplexing")]
    public async Task Within_transaction()
    {
        await using var conn = await OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT");

        await using (var tx = await conn.BeginTransactionAsync())
        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (foo) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(1);
            // Don't complete
            await tx.CommitAsync();
        }

        await using (var tx = await conn.BeginTransactionAsync())
        await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (foo) FROM STDIN BINARY"))
        {
            await writer.StartRowAsync();
            await writer.WriteAsync(2);
            await writer.CompleteAsync();
            // Don't commit
        }

        await using (var tx = await conn.BeginTransactionAsync())
        {
            await using (var writer = await conn.BeginBinaryImportAsync($"COPY {table} (foo) FROM STDIN BINARY"))
            {
                await writer.StartRowAsync();
                await writer.WriteAsync(3);
                await writer.CompleteAsync();
            }
            await tx.CommitAsync();
        }

        Assert.That(async () => await conn.ExecuteScalarAsync($"SELECT COUNT(*) FROM {table}"), Is.EqualTo(1));
        Assert.That(async () => await conn.ExecuteScalarAsync($"SELECT foo FROM {table}"), Is.EqualTo(3));
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/4199")]
    public async Task Copy_from_is_not_supported_in_regular_command_execution()
    {
        // Run in a separate pool to protect other queries in multiplexing
        // because we're going to break the connection on CopyInResponse
        await using var dataSource = CreateDataSource();
        await using var conn = await dataSource.OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT");

        Assert.That(() => conn.ExecuteNonQuery($@"COPY {table} (foo) FROM stdin"), Throws.Exception.TypeOf<NotSupportedException>());
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/4974")]
    public async Task Copy_to_is_not_supported_in_regular_command_execution()
    {
        // Run in a separate pool to protect other queries in multiplexing
        // because we're going to break the connection on CopyInResponse
        await using var dataSource = CreateDataSource();
        await using var conn = await dataSource.OpenConnectionAsync();
        var table = await CreateTempTable(conn, "foo INT");

        Assert.That(() => conn.ExecuteNonQuery($@"COPY {table} (foo) TO stdin"), Throws.Exception.TypeOf<NotSupportedException>());
    }

    [Test, IssueLink("https://github.com/npgsql/npgsql/issues/5209")]
    [Platform(Exclude = "MacOsX", Reason = "Write might not throw an exception")]
    public async Task RawBinaryCopy_write_nre([Values] bool async)
    {
        await using var postmasterMock = PgPostmasterMock.Start(ConnectionString);
        await using var dataSource = CreateDataSource(postmasterMock.ConnectionString);
        await using var conn = await dataSource.OpenConnectionAsync();

        var server = await postmasterMock.WaitForServerConnection();
        await server
            .WriteCopyInResponse(isBinary: true)
            .FlushAsync();

        await using var stream = await conn.BeginRawBinaryCopyAsync("COPY SomeTable (field_text, field_int4) FROM STDIN");
        server.Close();
        var value = Encoding.UTF8.GetBytes(new string('a', conn.Settings.WriteBufferSize * 2));
        if (async)
            Assert.ThrowsAsync<GaussDBException>(async () => await stream.WriteAsync(value));
        else
            Assert.Throws<GaussDBException>(() => stream.Write(value));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Broken));
    }

    #endregion

    #region Utils

    // Builds a binary COPY header without rows. extensionPayload represents the protocol header extension
    // area after extLen; for file_has_encoding this is the 2-byte file encoding marker, but tests keep it
    // opaque because the driver only needs to preserve stream alignment.
    static byte[] BuildHeaderOnlyPayload(int flags, byte[] extensionPayload)
    {
        var payload = new List<byte>(GaussDBRawCopyStream.BinarySignature.Length + 8 + extensionPayload.Length);
        payload.AddRange(GaussDBRawCopyStream.BinarySignature);
        AppendInt32BigEndian(payload, flags);
        AppendInt32BigEndian(payload, extensionPayload.Length);
        payload.AddRange(extensionPayload);
        return payload.ToArray();
    }

    // Builds a header followed by a single row. This lets mock-server tests place a GaussDB encoding
    // extension before real row data and assert that the first typed read is not shifted by those bytes.
    static byte[] BuildHeaderAndSingleRowPayload(int flags, byte[] extensionPayload, byte[][] rowFields)
    {
        var payload = new List<byte>(GaussDBRawCopyStream.BinarySignature.Length + 8 + extensionPayload.Length + 128);
        payload.AddRange(GaussDBRawCopyStream.BinarySignature);
        AppendInt32BigEndian(payload, flags);
        AppendInt32BigEndian(payload, extensionPayload.Length);
        payload.AddRange(extensionPayload);

        AppendInt16BigEndian(payload, checked((short)rowFields.Length));
        foreach (var field in rowFields)
        {
            AppendInt32BigEndian(payload, field.Length);
            payload.AddRange(field);
        }

        return payload.ToArray();
    }

    static byte[] BuildTrailerPayload()
    {
        var payload = new List<byte>(2);
        AppendInt16BigEndian(payload, -1);
        return payload.ToArray();
    }

    // Builds a binary COPY payload with a header, zero or more rows and optionally the Int16 -1
    // trailer. Used by the split-across-CopyData regression tests to exercise row/field reads that
    // span message boundaries at arbitrary offsets.
    static byte[] BuildHeaderAndRowsPayload(int flags, byte[] extensionPayload, byte[][][] rowsFields, bool trailer)
    {
        var payload = new List<byte>(GaussDBRawCopyStream.BinarySignature.Length + 8 + extensionPayload.Length + 128 * rowsFields.Length);
        payload.AddRange(GaussDBRawCopyStream.BinarySignature);
        AppendInt32BigEndian(payload, flags);
        AppendInt32BigEndian(payload, extensionPayload.Length);
        payload.AddRange(extensionPayload);

        foreach (var rowFields in rowsFields)
        {
            AppendInt16BigEndian(payload, checked((short)rowFields.Length));
            foreach (var field in rowFields)
            {
                AppendInt32BigEndian(payload, field.Length);
                payload.AddRange(field);
            }
        }

        if (trailer)
            AppendInt16BigEndian(payload, -1);
        return payload.ToArray();
    }

    static IEnumerable<byte[]> SplitIntoChunks(byte[] payload, int chunkSize)
    {
        for (var offset = 0; offset < payload.Length; offset += chunkSize)
        {
            var length = Math.Min(chunkSize, payload.Length - offset);
            var chunk = new byte[length];
            Buffer.BlockCopy(payload, offset, chunk, 0, length);
            yield return chunk;
        }
    }

    static byte[] Concat(params byte[][] payloads)
    {
        var payload = new List<byte>();
        foreach (var item in payloads)
            payload.AddRange(item);
        return payload.ToArray();
    }

    static (byte[] HeaderAndRowPayload, byte[] TrailerPayload) SplitPayloadAfterFirstRow(byte[] payload)
    {
        var offset = GaussDBRawCopyStream.BinarySignature.Length;
        offset += 4; // flags
        var extensionLen = ReadInt32BigEndian(payload, offset);
        offset += 4 + extensionLen;

        var columnCount = ReadInt16BigEndian(payload, offset);
        offset += 2;
        for (var i = 0; i < columnCount; i++)
        {
            var fieldLength = ReadInt32BigEndian(payload, offset);
            offset += 4;
            if (fieldLength != -1)
                offset += fieldLength;
        }

        var headerAndRow = new byte[offset];
        Buffer.BlockCopy(payload, 0, headerAndRow, 0, offset);

        var trailerLength = payload.Length - offset;
        var trailer = new byte[trailerLength];
        Buffer.BlockCopy(payload, offset, trailer, 0, trailerLength);
        return (headerAndRow, trailer);
    }

    static async Task<byte[]> ReadRequiredCopyDataPayload(PgServerMock server)
    {
        List<byte> seenCodes = [];
        const int maxMessages = 8;
        for (var i = 0; i < maxMessages; i++)
        {
            var (code, payload) = await ReadFrontendMessage(server);
            seenCodes.Add(code);
            if (code == (byte)'d')
                return payload;
        }

        Assert.Fail($"Expected frontend CopyData within {maxMessages} messages, but saw: {FormatMessageCodes(seenCodes)}");
        return null!;
    }

    static async Task ReadUntilCopyDone(PgServerMock server)
    {
        List<byte> seenCodes = [];
        const int maxMessages = 8;
        for (var i = 0; i < maxMessages; i++)
        {
            var (code, _) = await ReadFrontendMessage(server);
            seenCodes.Add(code);
            if (code == (byte)'c')
                return;
        }

        Assert.Fail($"Expected frontend CopyDone within {maxMessages} messages, but saw: {FormatMessageCodes(seenCodes)}");
    }

    static async Task<byte[]> ReadAllCopyDataPayloadsUntilCopyDone(PgServerMock server)
    {
        var payload = new List<byte>();
        List<byte> seenCodes = [];
        const int maxMessages = 16;
        for (var i = 0; i < maxMessages; i++)
        {
            var (code, chunk) = await ReadFrontendMessage(server);
            seenCodes.Add(code);
            switch (code)
            {
            case (byte)'d':
                payload.AddRange(chunk);
                break;
            case (byte)'c':
                return payload.ToArray();
            default:
                Assert.Fail($"Unexpected frontend message '{FormatMessageCode(code)}' while waiting for CopyDone. Seen: {FormatMessageCodes(seenCodes)}");
                return null!;
            }
        }

        Assert.Fail($"Expected frontend CopyDone within {maxMessages} messages, but saw: {FormatMessageCodes(seenCodes)}");
        return null!;
    }

    static async Task<(byte Code, byte[] Payload)> ReadFrontendMessage(PgServerMock server)
    {
        var readBuffer = server.ReadBuffer;
        await readBuffer.EnsureAsync(5);
        var code = readBuffer.ReadByte();
        var payloadLength = readBuffer.ReadInt32() - 4;

        var payload = new byte[payloadLength];
        if (payloadLength > 0)
        {
            await readBuffer.EnsureAsync(payloadLength);
            readBuffer.ReadBytes(payload, 0, payloadLength);
        }

        return (code, payload);
    }

    static void WriteCopyOutResponse(PgServerMock server, short numColumns)
    {
        var writeBuffer = server.WriteBuffer;
        writeBuffer.WriteByte((byte)'H');
        writeBuffer.WriteInt32(4 + 1 + 2 + 2 * numColumns);
        writeBuffer.WriteByte(1);
        writeBuffer.WriteInt16(numColumns);
        for (var i = 0; i < numColumns; i++)
            writeBuffer.WriteInt16(1);
    }

    static void WriteCopyData(PgServerMock server, byte[] payload)
    {
        var writeBuffer = server.WriteBuffer;
        writeBuffer.WriteByte((byte)'d');
        writeBuffer.WriteInt32(4 + payload.Length);
        writeBuffer.WriteBytes(payload);
    }

    static void WriteCopyDone(PgServerMock server)
    {
        var writeBuffer = server.WriteBuffer;
        writeBuffer.WriteByte((byte)'c');
        writeBuffer.WriteInt32(4);
    }

    static void AssertBinaryCopyHeader(byte[] payload, int expectedFlags)
    {
        Assert.That(payload.AsSpan(0, GaussDBRawCopyStream.BinarySignature.Length).ToArray(),
            Is.EqualTo(GaussDBRawCopyStream.BinarySignature));
        Assert.That(ReadInt32BigEndian(payload, GaussDBRawCopyStream.BinarySignature.Length), Is.EqualTo(expectedFlags));
    }

    static void AssertBinaryCopyFirstRow(byte[] payload, short expectedColumnCount, uint expectedFirstFieldAsUInt32, int expectedSecondFieldAsInt32)
    {
        var offset = GaussDBRawCopyStream.BinarySignature.Length;
        offset += 4; // flags
        var extensionLen = ReadInt32BigEndian(payload, offset);
        offset += 4 + extensionLen;

        Assert.That(ReadInt16BigEndian(payload, offset), Is.EqualTo(expectedColumnCount));
        offset += 2;

        Assert.That(ReadInt32BigEndian(payload, offset), Is.EqualTo(4));
        offset += 4;
        Assert.That(ReadUInt32BigEndian(payload, offset), Is.EqualTo(expectedFirstFieldAsUInt32));
        offset += 4;

        Assert.That(ReadInt32BigEndian(payload, offset), Is.EqualTo(4));
        offset += 4;
        Assert.That(ReadInt32BigEndian(payload, offset), Is.EqualTo(expectedSecondFieldAsInt32));
    }

    static byte[] Int32ToBigEndianBytes(int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(bytes, value);
        return bytes;
    }

    static byte[] UInt32ToBigEndianBytes(uint value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        return bytes;
    }

    static void AppendInt16BigEndian(List<byte> payload, short value)
    {
        var bytes = new byte[2];
        BinaryPrimitives.WriteInt16BigEndian(bytes, value);
        payload.AddRange(bytes);
    }

    static void AppendInt32BigEndian(List<byte> payload, int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(bytes, value);
        payload.AddRange(bytes);
    }

    static short ReadInt16BigEndian(byte[] payload, int offset)
        => BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(offset, 2));

    static int ReadInt32BigEndian(byte[] payload, int offset)
        => BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(offset, 4));

    static uint ReadUInt32BigEndian(byte[] payload, int offset)
        => BinaryPrimitives.ReadUInt32BigEndian(payload.AsSpan(offset, 4));

    static string FormatMessageCodes(IEnumerable<byte> codes)
    {
        var formattedCodes = new List<string>();
        foreach (var code in codes)
            formattedCodes.Add(FormatMessageCode(code));
        return string.Join(", ", formattedCodes);
    }

    static string FormatMessageCode(byte code)
        => $"{(char)code} (0x{code:X2})";

    /// <summary>
    /// Checks that the connector state is properly managed for COPY operations
    /// </summary>
    void StateAssertions(GaussDBConnection conn)
    {
        Assert.That(conn.Connector!.State, Is.EqualTo(ConnectorState.Copy));
        Assert.That(conn.State, Is.EqualTo(ConnectionState.Open));
        Assert.That(conn.FullState, Is.EqualTo(ConnectionState.Open | ConnectionState.Fetching));
        Assert.That(async () => await conn.ExecuteScalarAsync("SELECT 1"), Throws.Exception.TypeOf<GaussDBOperationInProgressException>());
    }

    #endregion
}
