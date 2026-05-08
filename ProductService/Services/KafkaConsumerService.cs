using Confluent.Kafka;
using ProductService.Models;
using System.Text.Json;

namespace ProductService.Services;

public class KafkaConsumerService : BackgroundService
{
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly IConfiguration _configuration;

    public static List<Product> Products = new()
    {
        new Product { Id = 1, Name = "Laptop",     Price = 75000, Stock = 10 },
        new Product { Id = 2, Name = "Phone",      Price = 25000, Stock = 25 },
        new Product { Id = 3, Name = "Headphones", Price = 3000,  Stock = 50 }
    };

    public KafkaConsumerService(
        ILogger<KafkaConsumerService> logger,
        IConfiguration configuration)
    {
        _logger = logger;
        _configuration = configuration;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() => ConsumeMessages(stoppingToken), stoppingToken);
    }

    private void ConsumeMessages(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _configuration["Kafka:BootstrapServers"],
            GroupId = "product-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        // Keep retrying until Kafka is ready
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
                consumer.Subscribe("order-placed");

                _logger.LogInformation("[Kafka] Connected! Listening on order-placed topic...");

                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var result = consumer.Consume(stoppingToken);
                        var orderEvent = JsonSerializer
                            .Deserialize<OrderPlacedEvent>(result.Message.Value);

                        if (orderEvent is null) continue;

                        var product = Products
                            .FirstOrDefault(p => p.Id == orderEvent.ProductId);

                        if (product is not null)
                        {
                            product.Stock -= orderEvent.Quantity;
                            _logger.LogInformation(
                                $"[Kafka] Stock updated — {product.Name}: {product.Stock} remaining");
                        }
                    }
                    catch (OperationCanceledException) { break; }
                    catch (Exception ex)
                    {
                        _logger.LogError($"[Kafka] Consume error: {ex.Message}");
                    }
                }

                consumer.Close();
                break;
            }
            catch (Exception ex)
            {
                // Kafka not ready yet — wait and retry
                _logger.LogWarning($"[Kafka] Not ready, retrying in 5s... ({ex.Message})");
                Thread.Sleep(5000);
            }
        }
    }
}

public class OrderPlacedEvent
{
    public int OrderId { get; set; }
    public int ProductId { get; set; }
    public int Quantity { get; set; }
    public DateTime PlacedAt { get; set; }
}