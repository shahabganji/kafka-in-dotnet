// Generated from schemas/order-item.avsc — keep in sync.
namespace Contracts;

public partial class OrderItem : global::Avro.Specific.ISpecificRecord
{
    public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
        "{\"type\":\"record\",\"name\":\"OrderItem\",\"namespace\":\"Contracts\",\"fields\":[" +
        "{\"name\":\"OrderId\",\"type\":\"string\"}," +
        "{\"name\":\"ItemId\",\"type\":\"string\"}," +
        "{\"name\":\"ProductName\",\"type\":\"string\"}," +
        "{\"name\":\"Price\",\"type\":\"double\"}," +
        "{\"name\":\"Quantity\",\"type\":\"int\"}]}");

    public virtual global::Avro.Schema Schema => _SCHEMA;

    public string OrderId { get; set; } = string.Empty;
    public string ItemId { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public double Price { get; set; }
    public int Quantity { get; set; }

    public virtual object Get(int fieldPos) => fieldPos switch
    {
        0 => OrderId,
        1 => ItemId,
        2 => ProductName,
        3 => Price,
        4 => Quantity,
        _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
    };

    public virtual void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: OrderId = (string)fieldValue; break;
            case 1: ItemId = (string)fieldValue; break;
            case 2: ProductName = (string)fieldValue; break;
            case 3: Price = (double)fieldValue; break;
            case 4: Quantity = (int)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
        }
    }
}
