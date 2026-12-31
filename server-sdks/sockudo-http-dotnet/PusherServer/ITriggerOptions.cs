using System.Collections.Generic;

namespace PusherServer
{
    /// <summary>
    /// Additional options that can be used when triggering an event.
    /// </summary>
    public interface ITriggerOptions
    {
        /// <summary>
        /// Gets or sets the Socket ID for a consuming Trigger
        /// </summary>
        string SocketId { get; set; }

        /// <summary>
        /// List of attributes that should be returned for each unique channel triggered to.
        /// </summary>
        List<string> Info { get; set; }

    }

    /// <summary>
    /// Optional trigger options that carry a stable message identity.
    /// </summary>
    public interface IMessageIdTriggerOptions
    {
        /// <summary>
        /// An optional stable message identity for per-channel publish deduplication.
        /// </summary>
        string MessageId { get; set; }
    }
}
