using System.Runtime.Serialization;

namespace SockudoServer
{
    /*
    {"ok":true,"closed_connections":3}
    */

    /// <summary>
    /// The result of terminating every connection subscribed to a channel
    /// </summary>
    [DataContract]
    public class TerminateChannelConnectionsResult
    {
        /// <summary>
        /// Gets or sets whether the server accepted the request
        /// </summary>
        [DataMember(Name = "ok")]
        public bool Ok { get; set; }

        /// <summary>
        /// Gets or sets the number of connections closed across the cluster
        /// </summary>
        [DataMember(Name = "closed_connections")]
        public int ClosedConnections { get; set; }
    }
}
