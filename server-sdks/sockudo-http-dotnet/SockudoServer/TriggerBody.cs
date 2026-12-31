using System.Collections.Generic;

namespace SockudoServer
{
    /// <summary>
    /// Represents the payload to be sent when triggering events
    /// </summary>
    internal class TriggerBody
    {
        /// <summary>
        /// The name of the event
        /// </summary>
        public string name { get; set; }

        /// <summary>
        /// The event data
        /// </summary>
        public string data { get; set; }

        /// <summary>
        /// The channels the event should be triggered on.
        /// </summary>
        public string[] channels { get; set; }

        /// <summary>
        /// The id of a socket to be excluded from receiving the event.
        /// </summary>
        public string socket_id { get; set; }

        /// <summary>
        /// A comma-separated list of attributes that should be returned for each unique channel triggered to.
        /// </summary>
        public string info { get; set; }

        /// <summary>
        /// An optional idempotency key for deduplicating the trigger request.
        /// </summary>
        public string idempotency_key { get; set; }

        /// <summary>
        /// An optional stable message identity for per-channel publish deduplication.
        /// </summary>
        public string message_id { get; set; }

        /// <summary>
        /// Optional V2 extras for the event.
        /// </summary>
        public MessageExtras extras { get; set; }
    }
}
