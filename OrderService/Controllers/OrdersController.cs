using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using OrderService.Models;
using OrderService.Services;

namespace OrderService.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{
    private static readonly List<Order> _orders = new();
    private static int _nextId = 1;

    private readonly IHttpClientFactory _httpClientFactory;
    private readonly KafkaProducerService _kafkaProducer;

    public OrdersController(IHttpClientFactory httpClientFactory, KafkaProducerService kafkaProducer)
    {
        _httpClientFactory = httpClientFactory;
        _kafkaProducer = kafkaProducer;
    }

    [HttpGet]
    [Authorize]
    public IActionResult GetAll() => Ok(_orders);

    [HttpPost]
    [Authorize]
    public async Task<IActionResult> CreateOrder([FromBody] Order order)
    {
        // Service-to-service call — validate product exists in Product Service
        var client = _httpClientFactory.CreateClient("ProductService");
        var response = await client.GetAsync($"api/products/{order.ProductId}/exists");

        if (!response.IsSuccessStatusCode)
            return BadRequest("Could not reach Product Service.");

        var result = await response.Content.ReadFromJsonAsync<ProductAvailability>();

        if (result is null || !result.Available)
            return BadRequest($"Product {order.ProductId} is not available.");

        // Save order
        order.Id = _nextId++;
        order.Status = "Confirmed";
        order.CreatedAt = DateTime.UtcNow;
        _orders.Add(order);

        // Publish event to Kafka
        await _kafkaProducer.PublishOrderPlacedAsync(new OrderPlacedEvent
        {
            OrderId = order.Id,
            ProductId = order.ProductId,
            Quantity = order.Quantity,
            PlacedAt = order.CreatedAt
        });

        return CreatedAtAction(nameof(GetAll), new { id = order.Id }, order);

    }
}

// Local DTO to deserialize Product Service response
public record ProductAvailability(int ProductId, bool Available);