using Confluent.Kafka;
using OrderService.Models;
using System.Text.Json;

namespace OrderService.Services;

public class KafkaProducerService
{
    private readonly IProducer<Null, string> _producer;
    private const string Topic = "order-placed";

    public KafkaProducerService(IConfiguration configuration)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"]
        };
        _producer = new ProducerBuilder<Null, string>(config).Build();
    }

    public async Task PublishOrderPlacedAsync(OrderPlacedEvent orderEvent)
    {
        var message = JsonSerializer.Serialize(orderEvent);

        await _producer.ProduceAsync(Topic, new Message<Null, string>
        {
            Value = message
        });

        Console.WriteLine($"[Kafka] Published order-placed event for OrderId: {orderEvent.OrderId}");
    }
}