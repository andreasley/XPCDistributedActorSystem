@preconcurrency import XPC
import os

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
            if event === XPC_ERROR_CONNECTION_INVALID {
                Logger.xpc.error("XPCDaemonListener received XPC_ERROR_CONNECTION_INVALID")
                // TODO: Invalidate listener?
                return
            } else if event === XPC_ERROR_CONNECTION_INTERRUPTED {
                Logger.xpc.notice("XPCDaemonListener received XPC_ERROR_CONNECTION_INTERRUPTED")
                return
            }
            
            // Every client gets its own connection; the actor system keeps them alive until they're invalidated.
            let connection = XPCConnection(incomingConnection: event, actorSystem: actorSystem, codeSigningRequirement: actorSystem.codeSigningRequirement)
            actorSystem.addIncomingConnection(connection)
        }
        xpc_connection_activate(listener)
    }
    
    deinit
    {
        xpc_connection_cancel(listener)
    }
}
