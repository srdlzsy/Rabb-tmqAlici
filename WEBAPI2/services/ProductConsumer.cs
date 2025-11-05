
using Microsoft.AspNetCore.Connections;
using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace WEBAPI2.services
{


 
        public class ProductConsumer : BackgroundService
        {
            private readonly IConnection _connection;
            private readonly IModel _channel;
            private readonly ILogger<ProductConsumer> _logger;

            public ProductConsumer(ILogger<ProductConsumer> logger)
            {
                _logger = logger;

                // RabbitMQ bağlantısını oluştur
                var factory = new ConnectionFactory()
                {
                    HostName = "localhost",
                    AutomaticRecoveryEnabled = true
                };
                _connection = factory.CreateConnection();
                _channel = _connection.CreateModel();

                // Kuyruğu tanımla (varsa yeniden tanımlamak sorun oluşturmaz)
                _channel.QueueDeclare(
                    queue: "productQueue",
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null
                );
            }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = new EventingBasicConsumer(_channel);

            consumer.Received += (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);

                try
                {
                    // Mesajı deserialize et
                    var productDto = JsonConvert.DeserializeObject<ProductDto>(message);
                    _logger.LogInformation($"Mesaj alındı: {productDto.Name}, {productDto.Price}");

                    // Burada mesajı işleyebilirsiniz, veriyi metin dosyasına yaz
                    var filePath = "productMessages.txt"; // Kaydedilecek dosya yolu

                    // Mesajı metin dosyasına yaz
                    var text = $"Name: {productDto.Name}, Price: {productDto.Price}, Date: {DateTime.Now}\n";

                    // Dosyaya ekle
                    File.AppendAllText(filePath, text);

                    _logger.LogInformation($"Mesaj dosyaya kaydedildi: {text}");

                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Mesaj işlenirken hata oluştu.");
                }
            };

            _channel.BasicConsume(
                queue: "productQueue",
                autoAck: true, // Mesajı otomatik olarak onayla
                consumer: consumer
            );

            return Task.CompletedTask;
        }

        public override void Dispose()
            {
                _channel?.Close();
                _channel?.Dispose();
                _connection?.Close();
                _connection?.Dispose();
                base.Dispose();
            }
        public class ProductDto
        {
            public string Name { get; set; }
            public decimal Price { get; set; }
        }
    }
    }

