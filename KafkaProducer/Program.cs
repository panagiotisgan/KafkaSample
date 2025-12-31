using KafkaProducer;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

public class Program
{
	public static async Task Main(string[] args)
	{
		var builder = Host.CreateApplicationBuilder(args);

		builder.Services.AddMassTransit(x =>
		{
			x.UsingInMemory();
			// Add the Kafka rider
			x.AddRider(rider =>
			{
				// Configure the Kafka transport
				rider.UsingKafka((context, k) =>
				{
					k.ClientId = "TestWebApi.ClientId";
					// Kafka broker address
					k.Host("localhost:9092");
				});

				// Configure the producer for the 'Message' type
				rider.AddProducer<Message>(nameof(Message) + "-topic", (context, c) =>
				{
					//var schemaRegistryConfig = new SchemaRegistryConfig { Url = "http://localhost:5286/kafka-schemaregistry" };
					//var schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryConfig);

					//var jsonSchemaGeneratorSettings = new JsonSchemaGeneratorSettings()
					//{
					//	FlattenInheritanceHierarchy = true,
					//	AlwaysAllowAdditionalObjectProperties = true,
					//	SerializerSettings = new JsonSerializerSettings
					//	{
					//		NullValueHandling = NullValueHandling.Ignore
					//	}
					//};

					//var serializer = new JsonSerializer<Message>(
					//	schemaRegistryClient,
					//	jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings
					//).AsSyncOverAsync();

					//c.SetValueSerializer(serializer);

					//c.UseJsonSerializer();
				});
			});
		});

		var host = builder.Build();

		host.Start();

		// Get the producer from the service provider
		var producer = host.Services.GetRequiredService<ITopicProducer<Message>>();

		Console.WriteLine("Enter a message to send to the 'Message' topic and press Enter.");
		Console.WriteLine("Type 'quit' to exit.");

		while (true)
		{
			Console.Write("> ");
			var messageText = Console.ReadLine();

			if (string.IsNullOrWhiteSpace(messageText) || "quit".Equals(messageText, StringComparison.OrdinalIgnoreCase))
			{
				break;
			}

			try
			{
				// Produce the message
				await producer.Produce(new Message { Text = messageText });
				Console.WriteLine($"Message '{messageText}' sent.");
			}
			catch (Exception ex)
			{
				Console.WriteLine($"Error sending message: {ex.Message}");
			}
		}
	}
}
