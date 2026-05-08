using System.Text.Json;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using NotificationRabbitMQ.src.Config;
using NotificationRabbitMQ.Entities;


namespace NotificationRabbitMQ.Services
{
    public class RabbitMqPublisher : IAsyncDisposable
    {
        private IConnection? _connection;
        private IChannel? _channel;
        private readonly ConnectionFactory _factory;
        private readonly SemaphoreSlim _semaphore = new(1, 1);
        private const string ExchangeName = "notifications";

        public RabbitMqPublisher(IOptions<RabbitMqSettings> options)
        {
            var settings = options.Value;
            _factory = new ConnectionFactory
            {
                HostName = settings.HostName,
                Port = settings.Port,
                UserName = settings.UserName,
                Password = settings.Password,
                VirtualHost = settings.VirtualHost
            };
        }

        public async Task PublishAsync(NotificationMessage notificationMessage, CancellationToken cancellationToken = default)
        {
            await EnsureConnectionAsync(cancellationToken);
            var body = JsonSerializer.SerializeToUtf8Bytes(notificationMessage);
            var props = new BasicProperties { Persistent = true, ContentType = "application/json" };

            await _channel!.BasicPublishAsync(
            exchange: ExchangeName,
            routingKey: notificationMessage.Channel,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: cancellationToken);
        }
        private async Task EnsureConnectionAsync(CancellationToken cancellationToken)
        {
            if(_channel is { IsOpen: true })
                return;
            await _semaphore.WaitAsync(cancellationToken);
            try
            {
                if (_channel is { IsOpen: true })
                    return;
                _connection = await _factory.CreateConnectionAsync(cancellationToken);
                _channel    = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);
                await _channel.ExchangeDeclareAsync(ExchangeName, ExchangeType.Direct, durable: true, cancellationToken: cancellationToken);
            }
            finally
            {
                _semaphore.Release();
            }
        }

        async ValueTask IAsyncDisposable.DisposeAsync()
        {
            if (_channel is not null)
                await _channel.DisposeAsync();
            if (_connection is not null)
                await _connection.DisposeAsync();
        }
    }
}