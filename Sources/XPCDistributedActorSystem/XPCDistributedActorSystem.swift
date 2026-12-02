import Foundation
import Distributed
import Synchronization
import os
@preconcurrency import XPC

public final class XPCDistributedActorSystem : DistributedActorSystem
{
    public enum State: Sendable {
        case connecting
        case connected
        case disconnected
    }
    
    public enum Mode: Sendable {
        case receivingConnections
        case connectingToDaemon(serviceName: String)
        case connectingToXPCService(serviceName: String)
        /// Connects to an `XPCAnonymousListener` (possibly in the same process).
        case connectingToEndpoint(XPCEndpoint)
        
        var canReconnect: Bool {
            switch self {
            case .connectingToDaemon, .connectingToXPCService:
                return true
            case .receivingConnections, .connectingToEndpoint:
                // An anonymous listener that went away can't be found again through its old endpoint.
                return false
            }
        }
    }
    
    public enum ProtocolError: Swift.Error, LocalizedError {
        case noConnection
        case failedToFindValueInResponse
        case failedToFindActorForId(ActorID)
        
        public var errorDescription: String? {
            switch self {
            case .noConnection:
                "No active connection has been found"
            case .failedToFindValueInResponse:
                "Failed to find value in response"
            case .failedToFindActorForId(let actorID):
                "Failed to find actor for ID \(actorID)"
            }
        }
    }
    
    public typealias ActorID = Int
    public typealias InvocationEncoder = GenericInvocationEncoder
    public typealias InvocationDecoder = GenericInvocationDecoder
    public typealias ResultHandler = InvocationResultHandler
    public typealias SerializationRequirement = any Codable
    
    // In the connecting modes, this is the connection to the daemon/service.
    // In `receivingConnections` mode, it's the most recently connected client, so the server side can call back into it.
    private let xpcConnection: Mutex<XPCConnection?> = .init(nil)
    
    // All currently connected clients (only used in `receivingConnections` mode).
    let incomingConnections: Mutex<[ObjectIdentifier: XPCConnection]> = .init([:])
    
    let liveActorStorage = LiveActorStorage()
    let nextActorId: Mutex<ActorID> = .init(1)
    let codeSigningRequirement: CodeSigningRequirement?
    let mode: Mode
    
    /// How long a remote call waits for a reply before failing with `XPCError(.timedOut)`. `nil` waits indefinitely.
    public let requestTimeout: Duration?
    let state: Mutex<State> = .init(.disconnected)
    
    /// The current connection state. Only meaningful in the connecting modes; a receiving system is always `.disconnected`.
    public var connectionState: State {
        state.withLock { $0 }
    }
    let isInvalidated: Mutex<Bool> = .init(false)
    let reconnectAttempts: Mutex<Int> = .init(0)
    
    static let maximumReconnectDelay: Duration = .seconds(30)
    
    public init(mode: Mode, codeSigningRequirement: CodeSigningRequirement?, requestTimeout: Duration? = nil)
    {
        self.codeSigningRequirement = codeSigningRequirement
        self.mode = mode
        self.requestTimeout = requestTimeout
        
        connect()
    }
    
    /// Establishes the connection. Without a delay this happens synchronously, so the system is usable as soon as `init` returns.
    func connect(after delay: Duration? = nil)
    {
        guard !isInvalidated.withLock({ $0 }) else { return }
        
        if let delay {
            self.state.withLock { $0 = .connecting }
            Task {
                try? await Task.sleep(for: delay)
                // `invalidate()` may have been called while we were waiting.
                guard !isInvalidated.withLock({ $0 }) else { return }
                connect()
            }
            return
        }
        
        let connection: XPCConnection
        switch mode {
        case .receivingConnections:
            return
        case .connectingToDaemon(serviceName: let serviceName):
            connection = XPCConnection(daemonServiceName: serviceName, actorSystem: self, codeSigningRequirement: codeSigningRequirement)
        case .connectingToXPCService(serviceName: let serviceName):
            connection = XPCConnection(serviceName: serviceName, actorSystem: self, codeSigningRequirement: codeSigningRequirement)
        case .connectingToEndpoint(let endpoint):
            connection = XPCConnection(endpoint: endpoint, actorSystem: self, codeSigningRequirement: codeSigningRequirement)
        }
        
        xpcConnection.withLock { $0 = connection }
        state.withLock { $0 = .connected }
    }
    
    /// Called by listeners for every event on the listener connection.
    func handleListenerEvent(_ event: xpc_object_t, listenerName: String)
    {
        guard xpc_get_type(event) != XPC_TYPE_ERROR else {
            Logger.xpc.error("\(listenerName, privacy: .public) received XPC error: \(XPCError(error: event).localizedDescription, privacy: .public)")
            return
        }
        acceptIncomingConnection(event)
    }
    
    /// Wraps a new peer connection delivered by a listener. Every client gets its own connection; the system keeps them alive until they're invalidated.
    func acceptIncomingConnection(_ peer: xpc_connection_t)
    {
        let connection = XPCConnection(incomingConnection: peer, actorSystem: self, codeSigningRequirement: codeSigningRequirement)
        incomingConnections.withLock { $0[ObjectIdentifier(connection)] = connection }
        xpcConnection.withLock { $0 = connection }
    }
    
    private func removeIncomingConnection(_ connection: XPCConnection)
    {
        incomingConnections.withLock { _ = $0.removeValue(forKey: ObjectIdentifier(connection)) }
        xpcConnection.withLock { current in
            if current === connection {
                current = nil
            }
        }
    }
    
    /// Closes the connection and stops any reconnection attempts. The system can't be used afterwards.
    public func invalidate()
    {
        isInvalidated.withLock { $0 = true }
        state.withLock { $0 = .disconnected }
        
        let clients = incomingConnections.withLock { connections in
            defer { connections.removeAll() }
            return Array(connections.values)
        }
        for client in clients {
            client.close()
        }
        
        let connection = xpcConnection.withLock { connection in
            defer { connection = nil }
            return connection
        }
        connection?.close()
    }
    
    func onConnectionInvalidated(_ connection: XPCConnection)
    {
        guard !isInvalidated.withLock({ $0 }) else { return }
        
        // On the server side, a client going away is normal and doesn't affect the system as a whole.
        if case .receivingConnections = mode {
            removeIncomingConnection(connection)
            return
        }
        
        self.state.withLock { $0 = .disconnected }
        
        // The XPC connection becomes invalid if the specified service couldn't be found in the XPC service namespace.
        // Usually, this is because of a misconfiguration. However, there are scenarios where invalidations happen and need to be dealt with.
        // Example: After loading a deamon, its XPC listener isn't quite ready when trying to connect immediately.
        // In these cases, it's reasonable to try to reconnect – but with exponential backoff, so a misconfiguration doesn't turn into a busy loop.
        
        if self.mode.canReconnect {
            let attempt = reconnectAttempts.withLock { attempts in
                defer { attempts += 1 }
                return attempts
            }
            let delay = min(.milliseconds(100) * (1 << min(attempt, 16)), Self.maximumReconnectDelay)
            connect(after: delay)
        }
    }
    
    /// Called whenever a request completes successfully, so the next invalidation starts with a short retry delay again.
    func noteSuccessfulRequest()
    {
        reconnectAttempts.withLock { $0 = 0 }
    }

    func handleIncomingInvocation(connection: XPCConnection, message: XPCMessageWithObject)
    {
        Task {
            do {
                let invocationRequest = try message.extract(InvocationRequest.self)
                
                guard let localActor = self.liveActorStorage.get(invocationRequest.actorId) else {
                    throw ProtocolError.failedToFindActorForId(invocationRequest.actorId)
                }
                
                var invocationDecoder = InvocationDecoder(system: self, request: invocationRequest)
                
                try await self.executeDistributedTarget(
                    on: localActor,
                    target: RemoteCallTarget(invocationRequest.target),
                    invocationDecoder: &invocationDecoder,
                    handler: ResultHandler(xpcConnection: connection, request: message)
                )
            } catch {
                // Report the error to the caller. If even that fails, there's nothing left to do but log it.
                do {
                    let response = InvocationResponse(error: error)
                    let messageToSend = try XPCMessageWithObject(from: response, replyTo: message)
                    try await connection.reply(with: messageToSend)
                } catch let replyError {
                    Logger.xpc.error("Failed to send error response (\(error, privacy: .public)) to caller: \(replyError, privacy: .public)")
                }
            }
        }
    }

    public func makeInvocationEncoder() -> InvocationEncoder
    {
        InvocationEncoder()
    }
    
    public func remoteCall<Act, Err, Res>(on actor: Act, target: RemoteCallTarget, invocation: inout InvocationEncoder, throwing: Err.Type, returning: Res.Type) async throws -> Res where Act: DistributedActor, Act.ID == ActorID, Err: Error, Res: Codable
    {
        guard let xpcConnection = xpcConnection.withLock({ $0 }) else { throw ProtocolError.noConnection }
        
        let request = InvocationRequest(actorId: actor.id, target: target.identifier, invocation: invocation)
        let response = try await xpcConnection.send(request, expect: InvocationResponse<Res>.self)
        noteSuccessfulRequest()
        
        if let error = response.error {
            throw error.reconstructed() ?? error
        }
        
        guard let value = response.value else {
            throw ProtocolError.failedToFindValueInResponse
        }
        
        return value
    }
    
    public func remoteCallVoid<Act, Err>(on actor: Act, target: RemoteCallTarget, invocation: inout InvocationEncoder, throwing: Err.Type) async throws where Act: DistributedActor, Act.ID == ActorID, Err: Error 
    {
        guard let xpcConnection = xpcConnection.withLock({ $0 }) else { throw ProtocolError.noConnection }

        let request = InvocationRequest(actorId: actor.id, target: target.identifier, invocation: invocation)
        let response = try await xpcConnection.send(request, expect: InvocationResponse<Never>.self)
        noteSuccessfulRequest()

        if let error = response.error {
            throw error.reconstructed() ?? error
        }
    }
    
    public func actorReady<Act>(_ actor: Act) where Act : DistributedActor, ActorID == Act.ID
    {
        liveActorStorage.add(actor)
    }
    
    public func resolve<Act>(id: ActorID, as actorType: Act.Type) throws -> Act? where Act : DistributedActor, ActorID == Act.ID
    {
        liveActorStorage.get(id, as: actorType.self)
    }

    public func assignID<Act>(_ actorType: Act.Type) -> ActorID where Act : DistributedActor, Int == Act.ID
    {
        // IDs are assigned from a single counter shared by all actor types, because `LiveActorStorage` is keyed by ID alone.
        nextActorId.withLock { nextId in
            defer { nextId += 1 }
            return nextId
        }
    }
    
    public func resignID(_ id: XPCDistributedActorSystem.ActorID)
    {
        liveActorStorage.remove(id)
    }
}
