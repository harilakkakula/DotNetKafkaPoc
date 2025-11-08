using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using System.Threading;
using System.Threading.Tasks;

namespace OrderService.Services
{
    public class KafkaConsumerService : BackgroundService
    {
        private readonly string _bootstrapServers;

        public KafkaConsumerService(string bootstrapServers)
        {
            _bootstrapServers = bootstrapServers;
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            Task.Run(() => Consume(stoppingToken), stoppingToken);
            return Task.CompletedTask;
        }

        private void Consume(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = _bootstrapServers,
                GroupId = "orderservice-consumer",
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            consumer.Subscribe("user.created");

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var cr = consumer.Consume(stoppingToken);
                    System.Console.WriteLine($"Consumed message: {cr.Message.Value}");
                }
                catch { }
            }
        }
    }
}
