namespace NotificationRabbitMQ.Entities
{
    public record NotificationMessage
    {
        public string UserId { get; init; }
        public string Message { get; init; }
        public string Channel { get; init; }
        public string Subject { get; init; }
        public DateTime CreatedAt { get; init; }
    }
}