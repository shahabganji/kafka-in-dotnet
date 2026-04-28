// Generated from schemas/order.avsc — keep in sync.
// Inlined manually (no avrogen step) so the file-based C# apps stay self-contained.
namespace Contracts;

public partial class Order : global::Avro.Specific.ISpecificRecord
{
    public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
        "{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"Contracts\",\"fields\":[" +
        "{\"name\":\"OrderId\",\"type\":\"string\"}," +
        "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
        "{\"name\":\"CreatedAt\",\"type\":\"long\"}]}");

    public virtual global::Avro.Schema Schema => _SCHEMA;

    public string OrderId { get; set; } = string.Empty;
    public string CustomerId { get; set; } = string.Empty;
    public long CreatedAt { get; set; }

    public virtual object Get(int fieldPos) => fieldPos switch
    {
        0 => OrderId,
        1 => CustomerId,
        2 => CreatedAt,
        _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
    };

    public virtual void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: OrderId = (string)fieldValue; break;
            case 1: CustomerId = (string)fieldValue; break;
            case 2: CreatedAt = (long)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
        }
    }
}
