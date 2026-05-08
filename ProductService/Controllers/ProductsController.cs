using Microsoft.AspNetCore.Mvc;
using ProductService.Models;
using ProductService.Services;

namespace ProductService.Controllers;

[ApiController]
[Route("api/[controller]")]
public class ProductsController : ControllerBase
{
    // Simulating an in-memory DB
    private static readonly List<Product> _products = new()
    {
        new Product { Id = 1, Name = "Laptop",  Price = 75000, Stock = 10 },
        new Product { Id = 2, Name = "Phone",   Price = 25000, Stock = 25 },
        new Product { Id = 3, Name = "Headphones", Price = 3000, Stock = 50 }
    };

    // Use shared list from Kafka consumer
    private static List<Product> Products => KafkaConsumerService.Products;

    [HttpGet]
    public IActionResult GetAll() => Ok(_products);

    [HttpGet("{id}")]
    public IActionResult GetById(int id)
    {
        var product = _products.FirstOrDefault(p => p.Id == id);
        if (product is null) return NotFound($"Product {id} not found.");
        return Ok(product);
    }

    [HttpGet("{id}/exists")]
    public IActionResult Exists(int id)
    {
        var exists = _products.Any(p => p.Id == id && p.Stock > 0);
        return Ok(new { ProductId = id, Available = exists });
    }
}