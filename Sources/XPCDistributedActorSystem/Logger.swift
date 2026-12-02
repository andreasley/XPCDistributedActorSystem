import os

extension Logger
{
    /// Shared logger for the XPC distributed actor system. Filter in Console.app by subsystem `XPCDistributedActorSystem`.
    static let xpc = Logger(subsystem: "XPCDistributedActorSystem", category: "XPC")
}
