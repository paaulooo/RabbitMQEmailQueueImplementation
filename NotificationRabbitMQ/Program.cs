
using NotificationRabbitMQ.src.Config;
using NotificationRabbitMQ.Services;
using NotificationRabbitMQ.Services.Consumers;
using NotificationRabbitMQ.Entities;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();


// Configure the HTTP request pipeline.


builder.Services.Configure<RabbitMqSettings>(builder.Configuration.GetSection("RabbitMQ"));
builder.Services.AddSingleton<RabbitMqPublisher>();

builder.Services.AddHostedService<EmailConsumer>();


var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}
app.UseHttpsRedirection();

app.MapPost("/notifications", async (NotificationMessage message, RabbitMqPublisher publisher, CancellationToken cancellationToken) =>
{
    var msg = message with { CreatedAt = DateTime.UtcNow };
    await publisher.PublishAsync(msg, cancellationToken);
    return Results.Accepted();
}).WithName("SendNotification");


app.Run();

