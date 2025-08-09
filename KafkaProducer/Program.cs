using Confluent.Kafka;
using System.Text.Json;

public class Producer
{
    public static async Task Main(string[] args)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092"
        };

        var orderEvent = new OrderCreatedEvent
        {
            OrderId = Guid.NewGuid(),
            ProductName = "Curso de Kubernetes e C#",
            Price = 199.99m
        };
        
        var messageValue = JsonSerializer.Serialize(orderEvent);

        using (var producer = new ProducerBuilder<Null, string>(config).Build())
        {
            try
            {
                var deliveryResult = await producer.ProduceAsync("pedido.criado", new Message<Null, string> { Value = messageValue });

                Console.WriteLine($"Mensagem entregue ao tópico '{deliveryResult.TopicPartitionOffset}'");
            }
            catch (ProduceException<Null, string> e)
            {
                Console.WriteLine($"Falha na entrega da mensagem: {e.Error.Reason}");
            }
        }
    }
}