using Microsoft.Extensions.Options;
using NotificationRabbitMQ.src.Config;
using NotificationRabbitMQ.Entities;

namespace NotificationRabbitMQ.Services.Consumers
{
    public class EmailConsumer : BaseConsumer
    {
        protected override string QueueName  => "email_queue";
        protected override string RoutingKey => "email";

        public EmailConsumer(IOptions<RabbitMqSettings> options, ILogger<EmailConsumer> logger)
            : base(options, logger)
        {
        }

        protected override async Task HandleMessageAsync(NotificationMessage message, CancellationToken cancellationToken)
        {
            logger.LogInformation("Processando mensagem {UserId}: {Subject} - {Message}",
                message.UserId, message.Subject, message.Message);

            await Task.Delay(1000, cancellationToken); // Simulate email sending delay

            logger.LogInformation("Notificação enviada para o usuário {UserId}", message.UserId);
        }
    }
}
