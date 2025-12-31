using MassTransit;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace KafkaConsumer
{
    public class NotificationConsumer : IConsumer<NotificationMessage>
    {
        public async Task Consume(ConsumeContext<NotificationMessage> context)
        {
            var result = context.Message;
            Console.WriteLine($"Notification consumed with Id: '{result.NotificationId}' and message '{result.Message}' .");
        }
    }
}
