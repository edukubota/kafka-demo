namespace KafkaConsumer.Blazor.Services;
public class OrderCreatedEvent
{
    public Guid OrderId { get; set; }
    public string ProductName { get; set; }
    public decimal Price { get; set; }
}
