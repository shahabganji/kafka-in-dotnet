// Generated from schemas/customer-loyalty-upgraded.avsc — keep in sync.
namespace Contracts;

public partial class CustomerLoyaltyUpgraded : global::Avro.Specific.ISpecificRecord
{
    public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
        "{\"type\":\"record\",\"name\":\"CustomerLoyaltyUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
        "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
        "{\"name\":\"OrderId\",\"type\":\"string\"}," +
        "{\"name\":\"TotalAmount\",\"type\":\"double\"}," +
        "{\"name\":\"UpgradedAt\",\"type\":\"long\"}]}");

    public virtual global::Avro.Schema Schema => _SCHEMA;

    public string CustomerId { get; set; } = string.Empty;
    public string OrderId { get; set; } = string.Empty;
    public double TotalAmount { get; set; }
    public long UpgradedAt { get; set; }

    public virtual object Get(int fieldPos) => fieldPos switch
    {
        0 => CustomerId,
        1 => OrderId,
        2 => TotalAmount,
        3 => UpgradedAt,
        _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
    };

    public virtual void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: CustomerId = (string)fieldValue; break;
            case 1: OrderId = (string)fieldValue; break;
            case 2: TotalAmount = (double)fieldValue; break;
            case 3: UpgradedAt = (long)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
        }
    }
}
