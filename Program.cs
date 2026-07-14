using Microsoft.Data.SqlClient;
using System.Data;
using System.Data.SqlTypes;
using System.Globalization;
using Parquet;
using Parquet.Schema;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddRazorPages();

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader();
    });
});

var app = builder.Build();

static object? NormalizeSqlValue(object value)
{
    if (value is DBNull)
    {
        return null;
    }

    return value switch
    {
        string s => s,
        bool b => b,
        byte by => by,
        sbyte sb => sb,
        short sh => sh,
        ushort ush => ush,
        int i => i,
        uint ui => ui,
        long l => l,
        ulong ul => ul,
        float f => f,
        double d => d,
        decimal m => m,
        Guid g => g.ToString(),
        DateTime dt => dt.ToString("O", CultureInfo.InvariantCulture),
        DateTimeOffset dto => dto.ToString("O", CultureInfo.InvariantCulture),
        TimeSpan ts => ts.ToString(),
        byte[] bytes => Convert.ToBase64String(bytes),
        SqlString sqlString => sqlString.IsNull ? null : sqlString.Value,
        SqlBoolean sqlBool => sqlBool.IsNull ? null : sqlBool.Value,
        SqlByte sqlByte => sqlByte.IsNull ? null : sqlByte.Value,
        SqlInt16 sqlInt16 => sqlInt16.IsNull ? null : sqlInt16.Value,
        SqlInt32 sqlInt32 => sqlInt32.IsNull ? null : sqlInt32.Value,
        SqlInt64 sqlInt64 => sqlInt64.IsNull ? null : sqlInt64.Value,
        SqlSingle sqlSingle => sqlSingle.IsNull ? null : sqlSingle.Value,
        SqlDouble sqlDouble => sqlDouble.IsNull ? null : sqlDouble.Value,
        SqlDecimal sqlDecimal => sqlDecimal.IsNull ? null : sqlDecimal.Value,
        SqlDateTime sqlDateTime => sqlDateTime.IsNull ? null : sqlDateTime.Value.ToString("O", CultureInfo.InvariantCulture),
        SqlGuid sqlGuid => sqlGuid.IsNull ? null : sqlGuid.Value.ToString(),
        SqlBinary sqlBinary => sqlBinary.IsNull ? null : Convert.ToBase64String(sqlBinary.Value),
        SqlBytes sqlBytes => sqlBytes.IsNull ? null : Convert.ToBase64String(sqlBytes.Value),
        _ => value.ToString()
    };
}

static object? NormalizeForParquet(object? value)
{
    if (value is null || value is DBNull)
    {
        return null;
    }

    return NormalizeSqlValue(value);
}

static Type InferParquetFieldType(IReadOnlyList<object?> values)
{
    var sample = values.FirstOrDefault(value => value is not null);

    return sample switch
    {
        bool => typeof(bool?),
        byte => typeof(byte?),
        sbyte => typeof(sbyte?),
        short => typeof(short?),
        ushort => typeof(ushort?),
        int => typeof(int?),
        uint => typeof(uint?),
        long => typeof(long?),
        ulong => typeof(ulong?),
        float => typeof(float?),
        double => typeof(double?),
        decimal => typeof(decimal?),
        string => typeof(string),
        _ => typeof(string)
    };
}

static object? CoerceParquetValue(object? value, Type targetType)
{
    if (value is null)
    {
        return null;
    }

    var underlyingType = Nullable.GetUnderlyingType(targetType) ?? targetType;

    if (underlyingType == typeof(string))
    {
        return value.ToString();
    }

    if (underlyingType == typeof(byte[]))
    {
        return value;
    }

    if (underlyingType.IsInstanceOfType(value))
    {
        return value;
    }

    return Convert.ChangeType(value, underlyingType, CultureInfo.InvariantCulture);
}

static async Task WriteParquetColumnAsync(ParquetRowGroupWriter writer, DataField field, Array values, Type fieldType)
{
    var underlyingType = Nullable.GetUnderlyingType(fieldType) ?? fieldType;

    if (underlyingType == typeof(string))
    {
        var strings = (string[])values;
        var readOnlyMemories = strings
            .Select(value => value is null ? (ReadOnlyMemory<char>?)null : value.AsMemory())
            .ToArray();

        await writer.WriteAsync<ReadOnlyMemory<char>>(field, readOnlyMemories);
        return;
    }

    if (underlyingType == typeof(bool))
    {
        await writer.WriteAsync<bool>(field, new ReadOnlyMemory<bool?>((bool?[])values));
        return;
    }

    if (underlyingType == typeof(byte))
    {
        await writer.WriteAsync<byte>(field, new ReadOnlyMemory<byte?>((byte?[])values));
        return;
    }

    if (underlyingType == typeof(sbyte))
    {
        await writer.WriteAsync<sbyte>(field, new ReadOnlyMemory<sbyte?>((sbyte?[])values));
        return;
    }

    if (underlyingType == typeof(short))
    {
        await writer.WriteAsync<short>(field, new ReadOnlyMemory<short?>((short?[])values));
        return;
    }

    if (underlyingType == typeof(ushort))
    {
        await writer.WriteAsync<ushort>(field, new ReadOnlyMemory<ushort?>((ushort?[])values));
        return;
    }

    if (underlyingType == typeof(int))
    {
        await writer.WriteAsync<int>(field, new ReadOnlyMemory<int?>((int?[])values));
        return;
    }

    if (underlyingType == typeof(uint))
    {
        await writer.WriteAsync<uint>(field, new ReadOnlyMemory<uint?>((uint?[])values));
        return;
    }

    if (underlyingType == typeof(long))
    {
        await writer.WriteAsync<long>(field, new ReadOnlyMemory<long?>((long?[])values));
        return;
    }

    if (underlyingType == typeof(ulong))
    {
        await writer.WriteAsync<ulong>(field, new ReadOnlyMemory<ulong?>((ulong?[])values));
        return;
    }

    if (underlyingType == typeof(float))
    {
        await writer.WriteAsync<float>(field, new ReadOnlyMemory<float?>((float?[])values));
        return;
    }

    if (underlyingType == typeof(double))
    {
        await writer.WriteAsync<double>(field, new ReadOnlyMemory<double?>((double?[])values));
        return;
    }

    if (underlyingType == typeof(decimal))
    {
        await writer.WriteAsync<decimal>(field, new ReadOnlyMemory<decimal?>((decimal?[])values));
        return;
    }

    throw new NotSupportedException($"unsupported parquet column type '{fieldType}' for column '{field.Name}'");
}

static async Task<byte[]> ToParquetBytesAsync(List<Dictionary<string, object?>> rows)
{
    if (rows.Count == 0)
    {
        return Array.Empty<byte>();
    }

    var columns = rows[0].Keys.ToArray();
    var columnDefinitions = columns
        .Select(column => new
        {
            Name = column,
            Values = rows.Select(row => NormalizeForParquet(row.TryGetValue(column, out var value) ? value : null)).ToArray()
        })
        .ToArray();

    var parquetColumns = columnDefinitions
        .Select(column =>
        {
            var fieldType = InferParquetFieldType(column.Values);
            var typedValues = Array.CreateInstance(fieldType, column.Values.Length);

            for (var i = 0; i < column.Values.Length; i++)
            {
                typedValues.SetValue(CoerceParquetValue(column.Values[i], fieldType), i);
            }

            return new
            {
                Field = new DataField(column.Name, fieldType),
                FieldType = fieldType,
                Values = typedValues
            };
        })
        .ToList();

    await using var stream = new MemoryStream();
    var schema = new ParquetSchema(parquetColumns.Select(column => column.Field));

    await using (var writer = await ParquetWriter.CreateAsync(schema, stream))
    {
        using var rowGroupWriter = writer.CreateRowGroup();

        foreach (var column in parquetColumns)
        {
            await WriteParquetColumnAsync(rowGroupWriter, column.Field, column.Values, column.FieldType);
        }
    }

    return stream.ToArray();
}

static string BuildFabricConnectionString()
{
    // Replace with your actual Fabric SQL Endpoint connection settings.
    var servername = "";
    var dbname = "";
    return $"Server={servername};Database={dbname};Authentication=Active Directory Default;Encrypt=True;";
}

static string BuildSelectSql(string fullyQualifiedTableName, long? ts)
{
    var sql = $"SELECT * FROM {fullyQualifiedTableName}";
    sql += ts.HasValue ? " WHERE _ts > @ts ORDER BY _ts ASC" : " ORDER BY _ts DESC";
    return sql;
}

static async Task<List<Dictionary<string, object?>>> FetchRowsAsync(string connString, string fullyQualifiedTableName, long? ts)
{
    var results = new List<Dictionary<string, object?>>();

    using (var conn = new SqlConnection(connString))
    {
        await conn.OpenAsync();
        var sql = BuildSelectSql(fullyQualifiedTableName, ts);

        using (var cmd = new SqlCommand(sql, conn))
        {
            if (ts.HasValue)
            {
                cmd.Parameters.Add("@ts", SqlDbType.BigInt).Value = ts.Value;
            }

            using (var reader = await cmd.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    var row = new Dictionary<string, object?>();
                    for (int i = 0; i < reader.FieldCount; i++)
                    {
                        row[reader.GetName(i)] = NormalizeSqlValue(reader.GetValue(i));
                    }

                    results.Add(row);
                }
            }
        }
    }

    return results;
}

static async Task<IResult> BuildDataResultAsync(HttpContext context, List<Dictionary<string, object?>> rows, string parquetFileName)
{
    if (string.Equals(context.Request.Query["format"], "parquet", StringComparison.OrdinalIgnoreCase))
    {
        if (rows.Count == 0)
        {
            return Results.NoContent();
        }

        var parquetBytes = await ToParquetBytesAsync(rows);
        return Results.File(parquetBytes, "application/octet-stream", parquetFileName);
    }

    return Results.Ok(rows);
}

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
    // The default HSTS value is 30 days. You may want to change this for production scenarios, see https://aka.ms/aspnetcore-hsts.
    app.UseHsts();
}

app.UseHttpsRedirection();

app.UseRouting();

app.UseCors();
//app.UseAuthorization();

app.MapStaticAssets();
app.MapRazorPages()
   .WithStaticAssets();

app.MapGet("/api/questions-data", async (HttpContext context, long? ts) =>
{
    var connString = BuildFabricConnectionString();
    var rows = await FetchRowsAsync(connString, "DataModel4.PostDocs", ts);
    return await BuildDataResultAsync(context, rows, "questions-data.parquet");
});

app.MapGet("/api/user-data", async (HttpContext context, long? ts) =>
{
    var connString = BuildFabricConnectionString();
    var rows = await FetchRowsAsync(connString, "DataModel4.UserDocs", ts);
    return await BuildDataResultAsync(context, rows, "user-data.parquet");
});

app.Run();
