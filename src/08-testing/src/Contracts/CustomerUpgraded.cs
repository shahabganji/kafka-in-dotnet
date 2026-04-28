namespace Contracts;

/// <summary>
/// Avro contract for the <c>customer-upgraded</c> topic.
/// Mirrors <c>schemas/customer-upgraded.avsc</c> — keep in sync.
/// </summary>
public sealed class CustomerUpgraded : global::Avro.Specific.ISpecificRecord
{
    public static readonly global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
        "{\"type\":\"record\",\"name\":\"CustomerUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
        "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
        "{\"name\":\"UpgradedAt\",\"type\":\"long\"}," +
        "{\"name\":\"Tier\",\"type\":\"string\"}," +
        "{\"name\":\"Source\",\"type\":[\"null\",\"string\"],\"default\":null}]}");

    public global::Avro.Schema Schema => _SCHEMA;

    public string CustomerId { get; set; } = string.Empty;
    public long UpgradedAt { get; set; }
    public string Tier { get; set; } = string.Empty;
    public string? Source { get; set; }

    public object Get(int fieldPos) => fieldPos switch
    {
        0 => CustomerId,
        1 => UpgradedAt,
        2 => Tier,
        3 => Source!,
        _ => throw new global::Avro.AvroRuntimeException($"Bad index {fieldPos} in Get()")
    };

    public void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: CustomerId = (string)fieldValue; break;
            case 1: UpgradedAt = (long)fieldValue; break;
            case 2: Tier = (string)fieldValue; break;
            case 3: Source = (string?)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException($"Bad index {fieldPos} in Put()");
        }
    }
}
