using MassTransit;
using Microsoft.Extensions.Logging;

namespace KafkaConsumer
{
	public class KafkaMessageConsumer : IConsumer<Message>
	{
		private readonly ILogger<KafkaMessageConsumer> _logger;

		public KafkaMessageConsumer(ILogger<KafkaMessageConsumer> logger)
		{
			_logger = logger;
		}

		public Task Consume(ConsumeContext<Message> context)
		{
			var messagecontext = context.Message;

			_logger.LogInformation($"Consumed message: {messagecontext.Text}");
			//Console.WriteLine($"Consumed message: {messagecontext.Text}");

			return Task.CompletedTask;
		}
	}
}
