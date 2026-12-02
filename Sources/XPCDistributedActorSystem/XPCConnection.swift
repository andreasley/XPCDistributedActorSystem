@preconcurrency import XPC
import Synchronization
import os

actor XPCConnection
{   
    enum State {
        case created
        case active
        case notFound
        case invalidCodeSigning
        case closed
    }
        
    // XPC connection objects are thread-safe, so they can be used from nonisolated contexts (e.g. the event handler).
    private nonisolated(unsafe) let connection: xpc_connection_t
    
    // Weak, because the actor system owns its connections. A strong reference would create a retain cycle.
    private struct WeakActorSystem {
        weak var system: XPCDistributedActorSystem?
    }
    private let weakActorSystem: Mutex<WeakActorSystem>
    
    nonisolated var actorSystem: XPCDistributedActorSystem? {
        weakActorSystem.withLock { $0.system }
    }
    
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
    
    init(endpoint: XPCEndpoint, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        let connection = xpc_connection_create_from_endpoint(endpoint.raw)
        self.init(connection: connection, actorSystem: actorSystem, codeSigningRequirement: codeSigningRequirement)
    }
    
    private init(connection: sending xpc_connection_t, actorSystem: XPCDistributedActorSystem, codeSigningRequirement: CodeSigningRequirement?)
    {
        self.connection = connection
        self.weakActorSystem = .init(WeakActorSystem(system: actorSystem))
        
        if let codeSigningRequirement {
            let codeSigningRequirementStatus = xpc_connection_set_peer_code_signing_requirement(connection, codeSigningRequirement.requirement)
            guard codeSigningRequirementStatus == 0 else {
                // Never talk to a peer whose identity we can't verify – and don't leave the connection dangling either.
                setState(.invalidCodeSigning)
                xpc_connection_cancel(connection)
                return
            }
        }

        // The state must be `.active` before the connection is activated, because the first event (or a `send`) may happen immediately.
        setState(.active)
        // Capture weakly: the XPC connection object retains its handler, so a strong capture would keep this actor alive forever.
        xpc_connection_set_event_handler(connection) { [weak self] event in
            self?.handleEvent(event)
        }
        xpc_connection_activate(connection)
    }
    
    private nonisolated func setState(_ state: State)
    {
        _state.withLock { $0 = state }
    }

    nonisolated func close()
    {
        // Mark as closed first so the resulting XPC_ERROR_CONNECTION_INVALID isn't mistaken for an unexpected invalidation.
        setState(.closed)
        xpc_connection_cancel(connection)
    }
    
    // Runs synchronously on the connection's XPC queue, so events are observed in the order XPC delivers them.
    // Only actual messages are handed off to a task; errors are processed right here.
    nonisolated func handleEvent(_ event: xpc_object_t)
    {
        guard xpc_get_type(event) != XPC_TYPE_ERROR else {
            handleErrorEvent(event)
            return
        }

        actorSystem?.handleIncomingInvocation(connection: self, message: XPCMessageWithObject(raw: event))
    }
    
    private nonisolated func handleErrorEvent(_ event: xpc_object_t)
    {
        if event === XPC_ERROR_PEER_CODE_SIGNING_REQUIREMENT {
            setState(.invalidCodeSigning)
        } else if event === XPC_ERROR_CONNECTION_INVALID {
            guard state != .closed else { return } // We cancelled it ourselves
            setState(.notFound)
            actorSystem?.onConnectionInvalidated(self)
        } else if event === XPC_ERROR_CONNECTION_INTERRUPTED {
            // Interruptions can happen if, for example, the target process exits. However, daemons/agents are usually automatically restarted and the connection will work fine after that without having to recreate or reactivate it.
        } else if event === XPC_ERROR_TERMINATION_IMMINENT {
            // Only sent to XPC services; nothing to do, since all state lives in the actors.
        } else {
            Logger.xpc.error("XPCConnection received unhandled XPC error: \(XPCError(error: event).localizedDescription, privacy: .public)")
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
        let timeout = actorSystem?.requestTimeout
        
        // XPC itself can't cancel a pending reply, but we can stop waiting for it (on timeout or task cancellation).
        let pendingReply = PendingReply()
        let receivedMessage: xpc_object_t = try await withTaskCancellationHandler {
            try await pendingReply.wait(timeout: timeout) {
                xpc_connection_send_message_with_reply(connection, messageToSend.raw, nil) { message in
                    pendingReply.resume(returning: message)
                }
            }
        } onCancel: {
            pendingReply.resume(throwing: CancellationError())
        }
        
        let receivedMessageWithObject = XPCMessageWithObject(raw: receivedMessage)
        let extractedObject = try receivedMessageWithObject.extract(ObjectToReceive.self, actorSystem: actorSystem)
        return extractedObject
    }
    
    func reply(with messageToSend: sending XPCMessageWithObject) throws
    {
        guard state == .active else { throw XPCError(.connectionNotReady) }

        xpc_connection_send_message(connection, messageToSend.raw)
    }
}
