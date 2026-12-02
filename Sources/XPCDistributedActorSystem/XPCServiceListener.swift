@preconcurrency import XPC

public actor XPCServiceListener
{
    enum Error: Swift.Error {
        case previousInstanceExists
    }
    
    nonisolated(unsafe) static var shared: XPCServiceListener?

    let actorSystem: XPCDistributedActorSystem
    
    public init(actorSystem: XPCDistributedActorSystem) throws
    {
        guard Self.shared == nil else {
            throw Error.previousInstanceExists
        }
        self.actorSystem = actorSystem
        Self.shared = self
    }
    
    public nonisolated func run() -> Never
    {
        xpc_main { connection in
            guard let listener = XPCServiceListener.shared else { return }
            
            // Every client gets its own connection; the actor system keeps them alive until they're invalidated.
            let actorSystem = listener.actorSystem
            let connection = XPCConnection(incomingConnection: connection, actorSystem: actorSystem, codeSigningRequirement: actorSystem.codeSigningRequirement)
            actorSystem.addIncomingConnection(connection)
        }
    }
}
