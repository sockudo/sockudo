using System.Runtime.Serialization;

namespace PusherServer
{
    /*
    {"connections":42}
    */

    /// <summary>
    /// The app's current connection count across the cluster
    /// </summary>
    [DataContract]
    public class ConnectionCountResult
    {
        /// <summary>
        /// Gets or sets the number of connections
        /// </summary>
        [DataMember(Name = "connections")]
        public int Connections { get; set; }
    }
}
