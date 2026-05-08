using System.Text.Json;
using Microsoft.Extensions.Options;
using NotificationRabbitMQ.src.Config;
using NotificationRabbitMQ.Entities;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationRabbitMQ.Services.Consumers
{
    public abstract class BaseConsumer : BackgroundService
    {
        protected readonly ILogger logger;
        private readonly ConnectionFactory _factory;
        private IConnection? _connection;
        private IChannel? _channel;
        private string? _consumerTag;

        private const string ExchangeName = "notifications";
        private const string DlxName      = "notifications_dlx";
        private const string DlxQueueName = "notifications_dlx_queue";

        protected abstract string QueueName  { get; }
        protected abstract string RoutingKey { get; }
        protected abstract Task HandleMessageAsync(NotificationMessage message, CancellationToken cancellationToken);

        protected BaseConsumer(IOptions<RabbitMqSettings> options, ILogger logger)
        {
            this.logger  = logger;
            var settings = options.Value;
            _factory = new ConnectionFactory
            {
                HostName    = settings.HostName,
                Port        = settings.Port,
                UserName    = settings.UserName,
                Password    = settings.Password,
                VirtualHost = settings.VirtualHost
            };
        }

        protected override async Task ExecuteAsync(CancellationToken cancellationToken)
        {
            _connection = await _factory.CreateConnectionAsync(cancellationToken);
            _channel    = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

            await SetupTopologyAsync(cancellationToken);

            await _channel.BasicQosAsync(0, prefetchCount: 1, global: false, cancellationToken);

            var consumer = new AsyncEventingBasicConsumer(_channel);

            // ✅ ReceivedAsync (not Received) — required for AsyncEventingBasicConsumer
            consumer.ReceivedAsync += OnMessageReceivedAsync;

            _consumerTag = await _channel.BasicConsumeAsync(QueueName, autoAck: false, consumer, cancellationToken);

            logger.LogInformation("Consumer started for queue {QueueName}", QueueName);

            await Task.Delay(Timeout.Infinite, cancellationToken);
        }

        // ✅ Returns Task instead of async void — exceptions now propagate correctly
        private async Task OnMessageReceivedAsync(object sender, BasicDeliverEventArgs ea)
        {
            NotificationMessage? message = null;
            try
            {
                // ✅ Use ea.Body.Span — avoids unnecessary array allocation vs ToArray()
                message = JsonSerializer.Deserialize<NotificationMessage>(ea.Body.Span);

                if (message is null)
                    throw new InvalidOperationException("Failed to deserialize message.");

                await HandleMessageAsync(message, CancellationToken.None);

                await _channel!.BasicAckAsync(ea.DeliveryTag, multiple: false);

                logger.LogInformation("Message processed successfully. DeliveryTag: {DeliveryTag}", ea.DeliveryTag);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error processing message on queue {QueueName}. Routing to DLQ. DeliveryTag: {DeliveryTag}",
                    QueueName, ea.DeliveryTag);

                // ✅ requeue: false → routes to DLQ instead of causing an infinite retry loop
                await _channel!.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
            }
        }

        private async Task SetupTopologyAsync(CancellationToken cancellationToken)
        {
            // ✅ ExchangeType.Fanout (was incorrectly ExchangeName.Fanout — ExchangeName is a string constant)
            await _channel!.ExchangeDeclareAsync(DlxName, ExchangeType.Fanout, durable: true, cancellationToken: cancellationToken);
            await _channel.QueueDeclareAsync(DlxQueueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
            await _channel.QueueBindAsync(DlxQueueName, DlxName, routingKey: string.Empty, cancellationToken: cancellationToken);

            await _channel.ExchangeDeclareAsync(ExchangeName, ExchangeType.Direct, durable: true, cancellationToken: cancellationToken);

            // ✅ Dictionary<string, object?> to match RabbitMQ.Client v7 API signature
            var args = new Dictionary<string, object?>
            {
                { "x-dead-letter-exchange",    DlxName      },
                { "x-dead-letter-routing-key", string.Empty }
            };

            await _channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false,
                arguments: args, cancellationToken: cancellationToken);

            await _channel.QueueBindAsync(QueueName, ExchangeName, RoutingKey, cancellationToken: cancellationToken);
        }

        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            logger.LogInformation("Consumer stopping for queue {QueueName}", QueueName);

            if (_channel is not null)
            {
                // ✅ BasicCancelAsync takes the consumer tag, not the queue name
                if (_consumerTag is not null)
                    await _channel.BasicCancelAsync(_consumerTag, cancellationToken: cancellationToken);

                await _channel.DisposeAsync();
            }

            if (_connection is not null)
                await _connection.DisposeAsync();

            await base.StopAsync(cancellationToken);
        }
    }
}
