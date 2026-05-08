namespace OrderService.Models;

public class OrderPlacedEvent
{
    public int OrderId { get; set; }
    public int ProductId { get; set; }
    public int Quantity { get; set; }
    public DateTime PlacedAt { get; set; }
}