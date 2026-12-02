@preconcurrency import XPC
import Synchronization

actor XPCConnection
{   
    enum State {
        case created
        case active
        case notFound
        case invalidCodeSigning
    }
        
    private let connection: xpc_connection_t
    private let actorSystem: XPCDistributedActorSystem
    
    // Guarded by a mutex (instead of actor isolation) so it can be updated synchronously from the initializer and the XPC event handler.
    private let _state: Mutex<State> = .init(.created)
    
    nonisolated var state: State {
        _state.withLock { $0 }
    }
    
    init(incomingConnection connection: sending xpc_connection_t, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        self.init(connection: connection, actorSystem: actorSystem, codeSigningRequirement: codeSigningRequirement)
    }
    
    init(daemonServiceName: String, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        let connection = xpc_connection_create_mach_service(daemonServiceName, nil, UInt64(XPC_CONNECTION_MACH_SERVICE_PRIVILEGED))
        self.init(connection: connection, actorSystem: actorSystem, codeSigningRequirement: codeSigningRequirement)
    }
    
    init(serviceName: String, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        let connection = xpc_connection_create(serviceName, nil)
        self.init(connection: connection, actorSystem: actorSystem, codeSigningRequirement: codeSigningRequirement)
    }
    
    private init(connection: sending xpc_connection_t, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        self.connection = connection
        self.actorSystem = actorSystem
        
        if let codeSigningRequirement {
            let codeSigningRequirementStatus = xpc_connection_set_peer_code_signing_requirement(connection, codeSigningRequirement.requirement)
            guard codeSigningRequirementStatus == 0 else {
                setState(.invalidCodeSigning)
                return
            }
        }

        // The state must be `.active` before the connection is activated, because the first event (or a `send`) may happen immediately.
        setState(.active)
        xpc_connection_set_event_handler(connection, handleEvent)
        xpc_connection_activate(connection)
    }
    
    private nonisolated func setState(_ state: State)
    {
        _state.withLock { $0 = state }
    }

    public func close()
    {
        xpc_connection_cancel(connection)
    }
    
    nonisolated func handleEvent(_ event: xpc_object_t)
    {
        Task {
            if event === XPC_ERROR_PEER_CODE_SIGNING_REQUIREMENT {
                self.setState(.invalidCodeSigning)
                return
            } else if event === XPC_ERROR_CONNECTION_INVALID {
                self.setState(.notFound)
                self.actorSystem.onConnectionInvalidated()
                return
            } else if event === XPC_ERROR_CONNECTION_INTERRUPTED {
                // Interruptions can happen if, for example, the target process exits. However, daemons/agents are usually automatically restarted and the connection will work fine after that without having to recreate or reactivate it.
                return
            }

            actorSystem.handleIncomingInvocation(connection: self, message: XPCMessageWithObject(raw: event))
        }
    }

    deinit
    {
        xpc_connection_cancel(connection)
    }
    
    func send<ObjectToSend, ObjectToReceive>(_ objectToSend: ObjectToSend, expect: ObjectToReceive.Type) async throws -> sending ObjectToReceive where ObjectToSend: Encodable, ObjectToReceive: Decodable
    {
        guard state == .active else { throw XPCError(.connectionNotReady) }
        
        let messageToSend = try XPCMessageWithObject(from: objectToSend)
        
        let receivedMessage: xpc_object_t = try await withCheckedThrowingContinuation { continuation in
            xpc_connection_send_message_with_reply(connection, messageToSend.raw, nil) { message in
                continuation.resume(returning: message)
            }
        }
        
        // TODO: Implement timeout
        
        let receivedMessageWithObject = XPCMessageWithObject(raw: receivedMessage)
        let extractedObject = try receivedMessageWithObject.extract(ObjectToReceive.self)
        return extractedObject
    }
    
    func reply(with messageToSend: sending XPCMessageWithObject) throws
    {
        guard state == .active else { throw XPCError(.connectionNotReady) }

        xpc_connection_send_message(connection, messageToSend.raw)
    }
}
