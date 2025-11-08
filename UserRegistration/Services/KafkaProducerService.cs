using Confluent.Kafka;
using System.Threading.Tasks;

namespace UserRegistration.Services
{
    public class KafkaProducerService
    {
        private readonly IProducer<Null, string> _producer;

        public KafkaProducerService(string bootstrapServers)
        {
            var config = new ProducerConfig { BootstrapServers = bootstrapServers };
            var builder = new ProducerBuilder<Null, string>(config);

            while (true)
            {
                try
                {
                    _producer = builder.Build();
                    break;
                }
                catch
                {
                    System.Console.WriteLine("Waiting for Kafka...");
                    System.Threading.Thread.Sleep(2000);
                }
            }
        }

        public async Task ProduceAsync(string topic, string message)
        {
            await _producer.ProduceAsync(topic, new Message<Null, string> { Value = message });
        }
    }
}
