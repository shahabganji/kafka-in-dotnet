using System.Text.Json;
using Confluent.Kafka;

namespace KafkaStreamGettingStarted.Contracts;

public sealed class SystemTextJsonSerializer<T>(JsonSerializerOptions? options = null)
    : ISerializer<T>
{
    private readonly JsonSerializerOptions _options = options ?? new JsonSerializerOptions
        { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    public byte[] Serialize(T data, SerializationContext context)
    {
        return data is null ? [] : JsonSerializer.SerializeToUtf8Bytes(data, _options);
    }

    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        return JsonSerializer.Deserialize<T>(data, _options)
               ?? throw new InvalidOperationException();
    }
}

public sealed class SystemTextJsonDeserializer<T>(JsonSerializerOptions? options = null)
    : IDeserializer<T>
{
    private readonly JsonSerializerOptions _options = options ?? new JsonSerializerOptions
        { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        return JsonSerializer.Deserialize<T>(data, _options)
               ?? throw new InvalidOperationException();
    }
}