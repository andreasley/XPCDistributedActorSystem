@preconcurrency import XPC

public actor XPCDaemonListener
{
    let actorSystem: XPCDistributedActorSystem
    private let listener: xpc_connection_t
    
    public init(daemonServiceName: String, actorSystem: XPCDistributedActorSystem) throws
    {
        self.actorSystem = actorSystem
        let listener = xpc_connection_create_mach_service(daemonServiceName, nil, UInt64(XPC_CONNECTION_MACH_SERVICE_LISTENER))
        self.listener = listener

        xpc_connection_set_event_handler(listener) { event in
            actorSystem.handleListenerEvent(event, listenerName: "XPCDaemonListener")
        }
        xpc_connection_activate(listener)
    }
    
    deinit
    {
        xpc_connection_cancel(listener)
    }
}
