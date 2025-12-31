// See https://aka.ms/new-console-template for more information
using KafkaConsumer;
using MassTransit;
using Microsoft.Extensions.Hosting;

public class Program
{
	static async Task Main(string[] args)
	{

		Console.WriteLine("Consumer Start");

		//ConsumerConfig config = new()
		//{
		//	BootstrapServers = "localhost:9092",
		//	GroupId = "test-consumer-group",
		//	AutoOffsetReset = AutoOffsetReset.Earliest
		//};

		//var consumerBuilder = new ConsumerBuilder<string, string>(config);



		//using (var consumer = consumerBuilder.Build())
		//{
		//	consumer.Subscribe(topicName);

		//	Console.WriteLine($"✅ Listening for messages on topic '{topicName}'...");

		//	try
		//	{
		//		while (true)
		//		{
		//			try
		//			{
		//				var result = consumer.Consume(CancellationToken.None);

		//				Console.WriteLine($"Consumed message '{result.Message.Value}' at: '{result.TopicPartitionOffset}'.");
		//			}
		//			catch (ConsumeException e)
		//			{
		//				Console.WriteLine($"Error occured: {e.Error.Reason}");
		//			}
		//		}
		//	}
		//	catch (OperationCanceledException)
		//	{
		//		Console.WriteLine("❌ Consumer cancelled.");
		//	}
		//	finally
		//	{
		//		consumer.Close(); // Commit offsets and leave group cleanly
		//	}
		//}
		var builder = Host.CreateApplicationBuilder(args);

		builder.Services.AddMassTransit(x =>
		{
			const string kafkaServers = "localhost:9092";
			const string messageConsumerGroup = "message-consumer-group"; //To ensure load balancing, the consumer group specified should be unique to the application
			const string topicName = nameof(Message) + "-topic";

			x.UsingInMemory((context, cfg) => cfg.ConfigureEndpoints(context));

			x.AddRider(rider =>
			{
				rider.AddConsumer<KafkaMessageConsumer>();

				rider.UsingKafka((context, k) =>
				{
					k.Host(kafkaServers);

					k.TopicEndpoint<Message>(topicName, messageConsumerGroup, e =>
					{
						e.ConfigureConsumer<KafkaMessageConsumer>(context);
						e.CreateIfMissing();
					});
				});
			});
		});

		//var provider = builder.Services.BuildServiceProvider();
		var host = builder.Build();

		host.Start();

		//var IConsumer = host.Services.GetRequiredService<IConsumer<Message>>();

		//await busControl.StartAsync(new CancellationTokenSource(TimeSpan.FromSeconds(10)).Token);

		Console.WriteLine("Started...");

		Console.ReadKey();

	}

}