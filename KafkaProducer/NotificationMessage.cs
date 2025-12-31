using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace KafkaProducer
{
    public class NotificationMessage
    {
        public int NotificationId { get; set; }
        public string Message { get; set; } = string.Empty;
    }
}
