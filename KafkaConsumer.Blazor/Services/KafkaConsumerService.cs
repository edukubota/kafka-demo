using Confluent.Kafka;
using System.Text.Json;

namespace KafkaConsumer.Blazor.Services
{
    public class KafkaConsumerService : IHostedService
    {
        private readonly IConsumer<Ignore, string> _consumer;
        private readonly List<OrderCreatedEvent> _orders = new();
        private CancellationTokenSource _cancellationTokenSource;

        // Eventos para notificar a página Blazor sobre mudanças
        public event Action OnOrderReceived;
        public event Action OnStatusChanged;

        // Propriedades para a página Blazor acessar os dados e o status
        public IEnumerable<OrderCreatedEvent> Orders => _orders;
        public string CurrentStatus { get; private set; } = "Aguardando mensagens do Kafka...";

        public KafkaConsumerService()
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = "localhost:9092",
                GroupId = "order-blazor-group",
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            _consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _consumer.Subscribe("pedido.criado");

            Task.Run(() => StartConsuming(_cancellationTokenSource.Token));

            return Task.CompletedTask;
        }

        private void StartConsuming(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var consumeResult = _consumer.Consume(cancellationToken);

                    CurrentStatus = $"Processando pedido {consumeResult.Offset}...";
                    OnStatusChanged?.Invoke();

                    var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(consumeResult.Message.Value);

                    _orders.Add(orderEvent);
                    OnOrderReceived?.Invoke();

                    // Simula o tempo de processamento da mensagem
                    Thread.Sleep(100);

                    // Commita o offset após o processamento bem-sucedido
                    _consumer.Commit(consumeResult);

                    CurrentStatus = "Processamento concluído. Aguardando a próxima mensagem...";
                    OnStatusChanged?.Invoke();
                }
            }
            catch (OperationCanceledException)
            {
                // Este é um estado normal de encerramento do consumidor.
                Console.WriteLine("Consumidor encerrado.");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Erro durante o consumo: {ex.Message}");
                // Em um ambiente de produção, você adicionaria uma estratégia de retry ou notificação de erro.
            }
            finally
            {
                _consumer.Close();
            }
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _cancellationTokenSource.Cancel();
            return Task.CompletedTask;
        }
    }
}