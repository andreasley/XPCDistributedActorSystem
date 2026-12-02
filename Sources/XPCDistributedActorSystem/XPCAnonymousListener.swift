@preconcurrency import XPC

/// Listens on an anonymous XPC connection. Clients connect through the listener's `endpoint`.
///
/// Useful for in-process tests and for handing out connections over an existing XPC channel.
public actor XPCAnonymousListener
{
    let actorSystem: XPCDistributedActorSystem
    private let listener: xpc_connection_t
    public nonisolated let endpoint: XPCEndpoint
    
    public init(actorSystem: XPCDistributedActorSystem)
    {
        self.actorSystem = actorSystem
        let listener = xpc_connection_create(nil, nil)
        self.listener = listener
        
        xpc_connection_set_event_handler(listener) { event in
            actorSystem.handleListenerEvent(event, listenerName: "XPCAnonymousListener")
        }
        xpc_connection_activate(listener)
        
        self.endpoint = XPCEndpoint(raw: xpc_endpoint_create(listener))
    }
    
    deinit
    {
        xpc_connection_cancel(listener)
    }
}
