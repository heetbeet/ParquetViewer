using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Compression;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetViewer.Engine.Exceptions;
using ParquetViewer.Engine.Types;
using System.Collections;
using System.Data;
using System.Text;

namespace ParquetViewer.Engine.Arrow
{
    public sealed class FeatherEngine : IParquetEngine
    {
        private static readonly CompressionCodecFactory CompressionCodecFactory = new();

        private readonly ArrowFileData[] _files;
        private readonly Schema _schema;
        private readonly long _recordCount;
        private Dictionary<string, string>? _customMetadata;
        private ArrowMetadata? _metadata;

        public List<string> Fields => _schema.FieldsList.Select(schemaField => schemaField.Name).ToList();

        public long RecordCount => _recordCount;

        public int NumberOfPartitions => _files.Length;

        public Dictionary<string, string> CustomMetadata => _customMetadata ??= BuildCustomMetadata(_schema);

        public string Path { get; }

        public IParquetMetadata Metadata => _metadata ??= new ArrowMetadata(_schema, _files, (int)Math.Min(RecordCount, int.MaxValue));

        private FeatherEngine(string fileOrFolderPath, params ArrowFileData[] files)
        {
            if (files.Length == 0)
            {
                throw new ArgumentException("No Arrow files provided", nameof(files));
            }

            _files = files;
            _schema = files[0].Schema;
            _recordCount = files.Sum(file => file.RowCount);
            Path = fileOrFolderPath;
        }

        public static bool CanOpenPath(string fileOrFolderPath)
        {
            if (File.Exists(fileOrFolderPath))
            {
                return Helpers.IsFeatherFile(fileOrFolderPath);
            }

            return Directory.Exists(fileOrFolderPath)
                && Helpers.ListFeatherFiles(fileOrFolderPath).Any();
        }

        public static Task<FeatherEngine> OpenFileOrFolderAsync(string fileOrFolderPath, CancellationToken cancellationToken)
        {
            if (File.Exists(fileOrFolderPath))
            {
                return OpenFileAsync(fileOrFolderPath, cancellationToken);
            }

            if (Directory.Exists(fileOrFolderPath))
            {
                return OpenFolderAsync(fileOrFolderPath, cancellationToken);
            }

            throw new FileNotFoundException($"Could not find file or folder at location: {fileOrFolderPath}");
        }

        public static async Task<FeatherEngine> OpenFileAsync(string featherFilePath, CancellationToken cancellationToken)
        {
            if (!File.Exists(featherFilePath))
            {
                throw new FileNotFoundException($"Could not find Feather/Arrow file at: {featherFilePath}");
            }

            try
            {
                var file = await ReadArrowFileAsync(featherFilePath, cancellationToken);
                return new FeatherEngine(featherFilePath, file);
            }
            catch (Exception ex) when (ex is not FileReadException && ex is not OperationCanceledException)
            {
                throw new FileReadException(ex);
            }
        }

        public static async Task<FeatherEngine> OpenFolderAsync(string folderPath, CancellationToken cancellationToken)
        {
            if (!Directory.Exists(folderPath))
            {
                throw new DirectoryNotFoundException($"Directory doesn't exist: {folderPath}");
            }

            var skippedFiles = new Dictionary<string, Exception>();
            var fileGroups = new Dictionary<string, List<ArrowFileData>>();

            foreach (var filePath in Helpers.ListFeatherFiles(folderPath))
            {
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    var file = await ReadArrowFileAsync(filePath, cancellationToken);
                    var schemaSignature = GetSchemaSignature(file.Schema);
                    if (!fileGroups.TryGetValue(schemaSignature, out var files))
                    {
                        files = [];
                        fileGroups.Add(schemaSignature, files);
                    }

                    files.Add(file);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    skippedFiles.Add(System.IO.Path.GetRelativePath(folderPath, filePath), ex);
                }
            }

            if (fileGroups.Keys.Count == 0)
            {
                if (skippedFiles.Count == 0)
                {
                    throw new FileNotFoundException("Directory contains no Feather or Arrow files.");
                }

                throw new AllFilesSkippedException(skippedFiles);
            }

            if (fileGroups.Keys.Count > 1)
            {
                foreach (var fileGroup in fileGroups.Values)
                {
                    Helpers.EZDispose(fileGroup);
                }

                throw new MultipleSchemasFoundException(fileGroups.Values
                    .Select(fileGroup => fileGroup.First().Schema.FieldsList.Select(field => field.Name).ToList())
                    .ToList());
            }

            if (skippedFiles.Count > 0)
            {
                Helpers.EZDispose(fileGroups.Values.First());
                throw new SomeFilesSkippedException(skippedFiles);
            }

            return new FeatherEngine(folderPath, fileGroups.Values.First().ToArray());
        }

        public Task<Func<bool, DataTable>> ReadRowsAsync(List<string> selectedFields, int offset, int recordCount,
            CancellationToken cancellationToken, IProgress<int>? progress = null)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(recordCount, nameof(recordCount));
            ArgumentOutOfRangeException.ThrowIfNegative(offset, nameof(offset));

            var recordsAvailable = Math.Max(RecordCount - offset, 0);
            var recordsToRead = (int)Math.Min(recordCount, recordsAvailable);
            var result = BuildDataTable(selectedFields, recordsToRead);

            long rowsBeforeFile = 0;
            var rowsRead = 0;
            foreach (var file in _files)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (rowsRead >= recordsToRead)
                {
                    break;
                }

                foreach (var batch in file.RecordBatches)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    var batchStart = rowsBeforeFile;
                    var batchEnd = batchStart + batch.Length;
                    rowsBeforeFile = batchEnd;

                    if (offset >= batchEnd)
                    {
                        continue;
                    }

                    var localOffset = (int)Math.Max(offset - batchStart, 0);
                    var localCount = Math.Min(batch.Length - localOffset, recordsToRead - rowsRead);
                    if (localCount <= 0)
                    {
                        continue;
                    }

                    PopulateDataTable(result, batch, selectedFields, localOffset, localCount, cancellationToken, progress);
                    rowsRead += localCount;
                }
            }

            result.DataSetSize = RecordCount;

            return Task.FromResult<Func<bool, DataTable>>(logProgress =>
                result.ToDataTable(cancellationToken, logProgress ? progress : null));
        }

        public Task WriteDataToParquetFileAsync(DataTable dataTable, string path, CancellationToken cancellationToken,
            IProgress<int> progress, Dictionary<string, string>? customMetadata) =>
            throw new NotSupportedException("Feather/Arrow files can be viewed and exported to tabular text formats, but Parquet export is not supported by the Arrow engine.");

        public void Dispose() => Helpers.EZDispose(_files);

        private static async Task<ArrowFileData> ReadArrowFileAsync(string filePath, CancellationToken cancellationToken)
        {
            try
            {
                await using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);
                using var reader = new ArrowFileReader(stream, CompressionCodecFactory);
                var recordBatchCount = await reader.RecordBatchCountAsync();
                var schema = reader.Schema;
                var recordBatches = new List<RecordBatch>(recordBatchCount);
                for (var i = 0; i < recordBatchCount; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    recordBatches.Add(await reader.ReadRecordBatchAsync(i, cancellationToken));
                }

                return new ArrowFileData(schema, recordBatches);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return await ReadArrowStreamAsync(filePath, cancellationToken);
            }
        }

        private static async Task<ArrowFileData> ReadArrowStreamAsync(string filePath, CancellationToken cancellationToken)
        {
            await using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);
            using var reader = new ArrowStreamReader(stream, CompressionCodecFactory);
            var schema = await reader.GetSchema(cancellationToken);
            var recordBatches = new List<RecordBatch>();

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var recordBatch = await reader.ReadNextRecordBatchAsync(cancellationToken);
                if (recordBatch is null)
                {
                    break;
                }

                recordBatches.Add(recordBatch);
            }

            return new ArrowFileData(schema, recordBatches);
        }

        private DataTableLite BuildDataTable(List<string> selectedFields, int expectedRecordCount)
        {
            var root = (ArrowSchemaElement)Metadata.SchemaTree;
            var result = new DataTableLite(expectedRecordCount);
            foreach (var fieldName in selectedFields)
            {
                var schema = (ArrowSchemaElement)root.GetChild(fieldName);
                result.AddColumn(fieldName, schema.ClrType, root);
            }

            return result;
        }

        private void PopulateDataTable(DataTableLite dataTable, RecordBatch batch, List<string> selectedFields,
            int localOffset, int localCount, CancellationToken cancellationToken, IProgress<int>? progress)
        {
            var selectedColumns = selectedFields.Select(fieldName =>
            {
                var fieldIndex = _schema.GetFieldIndex(fieldName, StringComparer.Ordinal);
                if (fieldIndex < 0)
                {
                    throw new ArgumentException($"Field `{fieldName}` was not found in the Arrow schema.");
                }

                return (Field: _schema.GetFieldByIndex(fieldIndex), Array: batch.Column(fieldIndex));
            }).ToArray();

            for (var rowIndex = localOffset; rowIndex < localOffset + localCount; rowIndex++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                dataTable.NewRow();
                var targetRow = dataTable.Rows[^1];

                for (var columnIndex = 0; columnIndex < selectedColumns.Length; columnIndex++)
                {
                    var selectedColumn = selectedColumns[columnIndex];
                    targetRow[columnIndex] = ConvertValue(selectedColumn.Array, selectedColumn.Field, rowIndex);
                    progress?.Report(1);
                }
            }
        }

        private static object ConvertValue(IArrowArray array, Field field, int index)
        {
            if (array is UnionArray unionArray)
            {
                return ConvertUnionValue(unionArray, field, index);
            }

            if (array.IsNull(index))
            {
                return DBNull.Value;
            }

            return array switch
            {
                BooleanArray booleanArray => ToDbValue(booleanArray.GetValue(index)),
                Int8Array int8Array => ToDbValue(int8Array.GetValue(index)),
                Int16Array int16Array => ToDbValue(int16Array.GetValue(index)),
                Int32Array int32Array => ToDbValue(int32Array.GetValue(index)),
                Int64Array int64Array => ToDbValue(int64Array.GetValue(index)),
                UInt8Array uint8Array => ToDbValue(uint8Array.GetValue(index)),
                UInt16Array uint16Array => ToDbValue(uint16Array.GetValue(index)),
                UInt32Array uint32Array => ToDbValue(uint32Array.GetValue(index)),
                UInt64Array uint64Array => ToDbValue(uint64Array.GetValue(index)),
                FloatArray floatArray => ToDbValue(floatArray.GetValue(index)),
                DoubleArray doubleArray => ToDbValue(doubleArray.GetValue(index)),
                StringArray stringArray => ToDbValue(stringArray.GetString(index)),
                LargeStringArray largeStringArray => ToDbValue(largeStringArray.GetString(index)),
                StringViewArray stringViewArray => ToDbValue(stringViewArray.GetString(index, Encoding.UTF8)),
                BinaryArray binaryArray => new ByteArrayValue(binaryArray.GetBytes(index).ToArray()),
                LargeBinaryArray largeBinaryArray => new ByteArrayValue(largeBinaryArray.GetBytes(index).ToArray()),
                BinaryViewArray binaryViewArray => new ByteArrayValue(binaryViewArray.GetBytes(index).ToArray()),
                Date32Array date32Array => ToDateOnly(date32Array.GetDateTime(index)),
                Date64Array date64Array => ToDateOnly(date64Array.GetDateTime(index)),
                Time32Array time32Array => ToTimeOnly(time32Array.GetValue(index), ((TimeBasedType)field.DataType).Unit),
                Time64Array time64Array => ToTimeOnly(time64Array.GetValue(index), ((TimeBasedType)field.DataType).Unit),
                TimestampArray timestampArray => ToDateTime(timestampArray.GetValue(index), ((TimestampType)field.DataType).Unit),
                DurationArray durationArray => ToTimeSpan(durationArray.GetValue(index), ((DurationType)field.DataType).Unit),
                Decimal32Array decimal32Array => ToDbValue(decimal32Array.GetDecimal(index)),
                Decimal64Array decimal64Array => ToDbValue(decimal64Array.GetDecimal(index)),
                Decimal128Array decimal128Array => ToDbValue(decimal128Array.GetValue(index)),
                Decimal256Array decimal256Array => TryGetDecimal256Value(decimal256Array, index),
                FixedSizeBinaryArray fixedSizeBinaryArray => new ByteArrayValue(fixedSizeBinaryArray.GetBytes(index).ToArray()),
                DictionaryArray dictionaryArray => ConvertDictionaryValue(dictionaryArray, field, index),
                MapArray mapArray => ConvertMapValue(mapArray, field, index),
                ListArray listArray => ConvertListValue(listArray.GetSlicedValues(index), GetValueField(field)),
                LargeListArray largeListArray => ConvertListValue(largeListArray.GetSlicedValues(index), GetValueField(field)),
                FixedSizeListArray fixedSizeListArray => ConvertListValue(fixedSizeListArray.GetSlicedValues(index), GetValueField(field)),
                ListViewArray listViewArray => ConvertListValue(listViewArray.GetSlicedValues(index), GetValueField(field)),
                StructArray structArray => ConvertStructValue(structArray, field, index),
                NullArray _ => DBNull.Value,
                _ => array.ToString() ?? string.Empty,
            };
        }

        private static object ToDbValue<T>(T? value) where T : struct =>
            value.HasValue ? value.Value : DBNull.Value;

        private static object ToDbValue(string? value) =>
            value ?? (object)DBNull.Value;

        private static object ConvertDictionaryValue(DictionaryArray dictionaryArray, Field field, int index)
        {
            var dictionaryType = (DictionaryType)field.DataType;
            var indexField = new Field("index", dictionaryType.IndexType, nullable: false);
            var physicalIndexValue = ConvertValue(dictionaryArray.Indices, indexField, index);
            var physicalIndex = Convert.ToInt32(physicalIndexValue);
            var dictionaryField = new Field(field.Name, dictionaryType.ValueType, field.IsNullable, field.Metadata);
            return ConvertValue(dictionaryArray.Dictionary, dictionaryField, physicalIndex);
        }

        private static object ConvertUnionValue(UnionArray unionArray, Field field, int index)
        {
            var unionType = (UnionType)field.DataType;
            var childIndex = GetUnionChildIndex(unionArray, unionType, unionArray.TypeIds[index]);
            var childField = unionType.Fields[childIndex];
            var valueIndex = unionArray is DenseUnionArray denseUnionArray
                ? denseUnionArray.ValueOffsets[index]
                : index;

            return ConvertValue(unionArray.Fields[childIndex], childField, valueIndex);
        }

        private static int GetUnionChildIndex(UnionArray unionArray, UnionType unionType, byte typeId)
        {
            var childIndex = System.Array.IndexOf(unionType.TypeIds, (int)typeId);
            if (childIndex >= 0)
            {
                return childIndex;
            }

            if (typeId < unionArray.Fields.Count)
            {
                return typeId;
            }

            throw new InvalidDataException($"Arrow union type id `{typeId}` does not match any child field.");
        }

        private static ListValue ConvertListValue(IArrowArray values, Field valueField)
        {
            var listValues = new ArrayList(values.Length);
            for (var i = 0; i < values.Length; i++)
            {
                listValues.Add(ConvertValue(values, valueField, i));
            }

            return new ListValue(listValues, GetClrType(valueField.DataType));
        }

        private static MapValue ConvertMapValue(MapArray mapArray, Field field, int index)
        {
            var mapType = (MapType)field.DataType;
            var keyField = mapType.KeyField;
            var valueField = mapType.ValueField;
            var start = mapArray.ValueOffsets[index];
            var length = mapArray.GetValueLength(index);

            var keys = new ArrayList(length);
            var values = new ArrayList(length);
            for (var i = start; i < start + length; i++)
            {
                keys.Add(ConvertValue(mapArray.Keys, keyField, i));
                values.Add(ConvertValue(mapArray.Values, valueField, i));
            }

            return new MapValue(keys, GetClrType(keyField.DataType), values, GetClrType(valueField.DataType));
        }

        private static StructValue ConvertStructValue(StructArray structArray, Field field, int index)
        {
            var structFields = ((NestedType)field.DataType).Fields;
            var schema = new ArrowSchemaElement(field);
            var table = new DataTableLite(1);
            foreach (var childField in structFields)
            {
                table.AddColumn(childField.Name, GetClrType(childField.DataType), schema);
            }

            table.NewRow();
            for (var i = 0; i < structFields.Count; i++)
            {
                table.Rows[0][i] = ConvertValue(structArray.Fields[i], structFields[i], index);
            }

            return new StructValue(table.GetRowAt(0));
        }

        private static Field GetValueField(Field field)
        {
            if (field.DataType is NestedType nestedType && nestedType.Fields.Count > 0)
            {
                return nestedType.Fields[0];
            }

            return new Field("item", field.DataType, true);
        }

        private static DateOnly ToDateOnly(DateTime? dateTime) =>
            dateTime.HasValue ? DateOnly.FromDateTime(dateTime.Value) : throw new InvalidDataException("Unexpected null Arrow date value.");

        private static DateTime ToDateTime(long? value, TimeUnit unit)
        {
            if (value is null)
            {
                throw new InvalidDataException("Unexpected null Arrow timestamp value.");
            }

            return DateTime.UnixEpoch.AddTicks(ToTicks(value.Value, unit));
        }

        private static TimeOnly ToTimeOnly(int? value, TimeUnit unit) =>
            value.HasValue
                ? ToTimeOnly(value.Value, unit)
                : throw new InvalidDataException("Unexpected null Arrow time value.");

        private static TimeOnly ToTimeOnly(long? value, TimeUnit unit)
        {
            if (value is null)
            {
                throw new InvalidDataException("Unexpected null Arrow time value.");
            }

            return new TimeOnly(ToTicks(value.Value, unit));
        }

        private static TimeSpan ToTimeSpan(long? value, TimeUnit unit)
        {
            if (value is null)
            {
                throw new InvalidDataException("Unexpected null Arrow duration value.");
            }

            return TimeSpan.FromTicks(ToTicks(value.Value, unit));
        }

        private static long ToTicks(long value, TimeUnit unit) => unit switch
        {
            TimeUnit.Second => value * TimeSpan.TicksPerSecond,
            TimeUnit.Millisecond => value * TimeSpan.TicksPerMillisecond,
            TimeUnit.Microsecond => value * 10,
            TimeUnit.Nanosecond => value / 100,
            _ => value,
        };

        private static object TryGetDecimal256Value(Decimal256Array decimal256Array, int index)
        {
            try
            {
                return decimal256Array.GetValue(index)?.ToString() ?? (object)DBNull.Value;
            }
            catch (OverflowException)
            {
                return decimal256Array.GetString(index) ?? (object)DBNull.Value;
            }
        }

        private static Type GetClrType(IArrowType dataType) => dataType.TypeId switch
        {
            ArrowTypeId.Boolean => typeof(bool),
            ArrowTypeId.Int8 => typeof(sbyte),
            ArrowTypeId.Int16 => typeof(short),
            ArrowTypeId.Int32 => typeof(int),
            ArrowTypeId.Int64 => typeof(long),
            ArrowTypeId.UInt8 => typeof(byte),
            ArrowTypeId.UInt16 => typeof(ushort),
            ArrowTypeId.UInt32 => typeof(uint),
            ArrowTypeId.UInt64 => typeof(ulong),
            ArrowTypeId.Float => typeof(float),
            ArrowTypeId.Double => typeof(double),
            ArrowTypeId.String or ArrowTypeId.LargeString or ArrowTypeId.StringView => typeof(string),
            ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.BinaryView or ArrowTypeId.FixedSizedBinary => typeof(ByteArrayValue),
            ArrowTypeId.Date32 or ArrowTypeId.Date64 => typeof(DateOnly),
            ArrowTypeId.Time32 or ArrowTypeId.Time64 => typeof(TimeOnly),
            ArrowTypeId.Timestamp => typeof(DateTime),
            ArrowTypeId.Duration => typeof(TimeSpan),
            ArrowTypeId.Decimal32 or ArrowTypeId.Decimal64 or ArrowTypeId.Decimal128 => typeof(decimal),
            ArrowTypeId.Decimal256 => typeof(string),
            ArrowTypeId.Dictionary => GetClrType(((DictionaryType)dataType).ValueType),
            ArrowTypeId.List or ArrowTypeId.LargeList or ArrowTypeId.FixedSizeList or ArrowTypeId.ListView => typeof(ListValue),
            ArrowTypeId.Map => typeof(MapValue),
            ArrowTypeId.Struct => typeof(StructValue),
            ArrowTypeId.Union => typeof(object),
            _ => typeof(string),
        };

        private static Dictionary<string, string> BuildCustomMetadata(Schema schema)
        {
            var metadata = new Dictionary<string, string>
            {
                ["ARROW:format"] = "Apache Arrow IPC / Feather"
            };

            foreach (var pair in schema.Metadata ?? new Dictionary<string, string>())
            {
                metadata[pair.Key] = pair.Value;
            }

            foreach (var field in schema.FieldsList)
            {
                foreach (var pair in field.Metadata ?? new Dictionary<string, string>())
                {
                    metadata[$"field:{field.Name}:{pair.Key}"] = pair.Value;
                }
            }

            return metadata;
        }

        private static string GetSchemaSignature(Schema schema) =>
            string.Join(Environment.NewLine, schema.FieldsList.Select(GetFieldSignature));

        private static string GetFieldSignature(Field field) =>
            $"{field.Name}:{field.IsNullable}:{GetTypeSignature(field.DataType)}";

        private static string GetTypeSignature(IArrowType type)
        {
            if (type is DictionaryType dictionaryType)
            {
                return $"{type.TypeId}({GetTypeSignature(dictionaryType.IndexType)}->{GetTypeSignature(dictionaryType.ValueType)})";
            }

            if (type is UnionType unionType)
            {
                return $"{type.TypeId}({unionType.Mode};{string.Join(",", unionType.TypeIds)};{string.Join(",", unionType.Fields.Select(GetFieldSignature))})";
            }

            if (type is NestedType nestedType)
            {
                return $"{type.TypeId}({string.Join(",", nestedType.Fields.Select(GetFieldSignature))})";
            }

            if (type is Decimal128Type decimal128Type)
            {
                return $"{type.TypeId}({decimal128Type.Precision},{decimal128Type.Scale})";
            }

            if (type is Decimal256Type decimal256Type)
            {
                return $"{type.TypeId}({decimal256Type.Precision},{decimal256Type.Scale})";
            }

            if (type is FixedSizeBinaryType fixedSizeBinaryType)
            {
                return $"{type.TypeId}({fixedSizeBinaryType.ByteWidth})";
            }

            if (type is TimeBasedType timeBasedType)
            {
                return $"{type.TypeId}({timeBasedType.Unit})";
            }

            return type.TypeId.ToString();
        }

        private sealed record ArrowFileData(Schema Schema, IReadOnlyList<RecordBatch> RecordBatches) : IDisposable
        {
            public long RowCount => RecordBatches.Sum(batch => batch.Length);

            public void Dispose() => Helpers.EZDispose(RecordBatches);
        }

        private sealed class ArrowMetadata : IParquetMetadata
        {
            public int ParquetVersion => 0;

            public int RowGroupCount { get; }

            public int RowCount { get; }

            public string CreatedBy => "Apache Arrow IPC / Feather";

            public ICollection<IRowGroupMetadata> RowGroups { get; }

            public IParquetSchemaElement SchemaTree { get; }

            public ArrowMetadata(Schema schema, IReadOnlyList<ArrowFileData> files, int recordCount)
            {
                SchemaTree = ArrowSchemaElement.FromSchema(schema);
                RowCount = recordCount;

                var rowGroups = new List<IRowGroupMetadata>();
                var ordinal = 0;
                foreach (var file in files)
                {
                    foreach (var batch in file.RecordBatches)
                    {
                        rowGroups.Add(new ArrowRowGroupMetadata(ordinal++, batch, schema));
                    }
                }

                RowGroups = rowGroups;
                RowGroupCount = RowGroups.Count;
            }
        }

        private sealed class ArrowRowGroupMetadata : IRowGroupMetadata
        {
            public int Ordinal { get; }

            public int RowCount { get; }

            public int ColumnCount { get; }

            public ICollection<ISortingColumnMetadata>? SortingColumns => null;

            public ICollection<IRowGroupColumnMetadata>? Columns { get; }

            public long FileOffset => 0;

            public long TotalByteSize => 0;

            public long TotalCompressedSize => 0;

            public ArrowRowGroupMetadata(int ordinal, RecordBatch batch, Schema schema)
            {
                Ordinal = ordinal;
                RowCount = batch.Length;
                ColumnCount = batch.ColumnCount;
                Columns = schema.FieldsList.Select((field, index) =>
                    new ArrowRowGroupColumnMetadata(index, field, batch.Length)).ToList<IRowGroupColumnMetadata>();
            }
        }

        private sealed class ArrowRowGroupColumnMetadata : IRowGroupColumnMetadata
        {
            public int? ColumnId { get; }

            public string? PathInSchema { get; }

            public string? Type { get; }

            public int? NumValues { get; }

            public long? TotalUncompressedSize => null;

            public long? TotalCompressedSize => null;

            public long? DataPageOffset => null;

            public long? IndexPageOffset => null;

            public long? DictionaryPageOffset => null;

            public IRowGroupColumnStatistics? Statistics => null;

            public long? BloomFilterOffset => null;

            public long? BloomFilterLength => null;

            public ArrowRowGroupColumnMetadata(int columnId, Field field, int rowCount)
            {
                ColumnId = columnId;
                PathInSchema = field.Name;
                Type = field.DataType.Name;
                NumValues = rowCount;
            }
        }

        internal sealed class ArrowSchemaElement : IParquetSchemaElement
        {
            private readonly Field? _field;
            private readonly IArrowType _dataType;
            private readonly Dictionary<string, ArrowSchemaElement> _children;

            public string Path { get; }

            public ICollection<IParquetSchemaElement> Children => _children.Values.ToList<IParquetSchemaElement>();

            public Type ClrType => GetClrType(_dataType);

            public FieldTypeId FieldType => _dataType.TypeId switch
            {
                ArrowTypeId.List or ArrowTypeId.LargeList or ArrowTypeId.FixedSizeList or ArrowTypeId.ListView => FieldTypeId.List,
                ArrowTypeId.Map => FieldTypeId.Map,
                ArrowTypeId.Struct => FieldTypeId.Struct,
                _ => FieldTypeId.Primitive,
            };

            public RepetitionTypeId? RepetitionType => _field?.IsNullable == false
                ? RepetitionTypeId.Required
                : RepetitionTypeId.Optional;

            public bool IsPrimitive => FieldType == FieldTypeId.Primitive;

            public string? Type => _dataType.Name;

            public int? TypeLength => _dataType is FixedSizeBinaryType fixedSizeBinaryType
                ? fixedSizeBinaryType.ByteWidth
                : null;

            public int? NumChildren => _children.Count;

            public string? ConvertedType => null;

            public int? Scale => _dataType switch
            {
                Decimal128Type decimal128Type => decimal128Type.Scale,
                Decimal256Type decimal256Type => decimal256Type.Scale,
                _ => null,
            };

            public int? Precision => _dataType switch
            {
                Decimal128Type decimal128Type => decimal128Type.Precision,
                Decimal256Type decimal256Type => decimal256Type.Precision,
                _ => null,
            };

            public object? LogicalType => new { Name = _dataType.Name, TypeId = _dataType.TypeId.ToString() };

            public ArrowSchemaElement(Field field)
                : this(field.Name, field.DataType, field)
            {
            }

            private ArrowSchemaElement(string path, IArrowType dataType, Field? field = null)
            {
                Path = path;
                _dataType = dataType;
                _field = field;
                _children = GetChildFields(dataType)
                    .Select(childField => new ArrowSchemaElement(childField))
                    .ToDictionary(child => child.Path);
            }

            public static ArrowSchemaElement FromSchema(Schema schema)
            {
                var root = new ArrowSchemaElement("schema", schema, null);
                root._children.Clear();
                foreach (var field in schema.FieldsList)
                {
                    var child = new ArrowSchemaElement(field);
                    root._children.Add(child.Path, child);
                }

                return root;
            }

            public IParquetSchemaElement GetChildCI(string name) =>
                GetChild(_children.Keys.FirstOrDefault(key => key.Equals(name, StringComparison.InvariantCultureIgnoreCase)) ?? name);

            public IParquetSchemaElement GetChild(string name) =>
                _children.TryGetValue(name, out var child)
                    ? child
                    : throw new MalformedFieldException($"Field schema path not found: `{Path}/{name}`");

            public IParquetSchemaElement GetListField() => GetSingleOrByName("item");

            public IParquetSchemaElement GetListItemField() => GetSingleOrByName("item");

            public IParquetSchemaElement GetSingleOrByName(string name)
            {
                if (_children.Count == 0)
                {
                    throw new MalformedFieldException($"Field `{Path}` has no children. Expected '{name}'.");
                }

                if (_children.Count == 1)
                {
                    return _children.First().Value;
                }

                return GetChild(name);
            }

            public IParquetSchemaElement GetMapKeyValueField() => this;

            public IParquetSchemaElement GetMapKeyField() => GetSingleOrByName("key");

            public IParquetSchemaElement GetMapValueField() => GetSingleOrByName("value");

            public override string ToString() => Path;

            private static IEnumerable<Field> GetChildFields(IArrowType dataType) =>
                dataType is MapType mapType
                    ? [mapType.KeyField, mapType.ValueField]
                    : dataType is NestedType nestedType ? nestedType.Fields : [];
        }
    }
}
