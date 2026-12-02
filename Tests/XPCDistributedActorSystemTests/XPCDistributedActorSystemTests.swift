import Testing
import Foundation
import Distributed
@preconcurrency import XPC
@testable import XPCDistributedActorSystem

// Two distinct actor types, to make sure IDs don't collide between types.
distributed actor Alpha {
    typealias ActorSystem = XPCDistributedActorSystem
    distributed func name() -> String { "alpha" }
}

distributed actor Beta {
    typealias ActorSystem = XPCDistributedActorSystem
    distributed func name() -> String { "beta" }
}

enum CalculatorError: Error, Codable, Equatable {
    case divisionByZero
    case outOfRange(Int)
}

struct NotCodableError: Error {
    let reason: String
}

@Suite("Actor IDs and storage")
struct ActorStorageTests
{
    @Test("IDs are unique across actor types")
    func uniqueIDsAcrossTypes() throws {
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        let alpha = Alpha(actorSystem: system)
        let beta = Beta(actorSystem: system)
        let alpha2 = Alpha(actorSystem: system)
        
        #expect(Set([alpha.id, beta.id, alpha2.id]).count == 3)
        
        // Each ID resolves to the correct actor
        #expect(try system.resolve(id: alpha.id, as: Alpha.self) === alpha)
        #expect(try system.resolve(id: beta.id, as: Beta.self) === beta)
        #expect(try system.resolve(id: alpha2.id, as: Alpha.self) === alpha2)
        
        // Resolving with the wrong type yields nil instead of the wrong actor
        #expect(try system.resolve(id: beta.id, as: Alpha.self) == nil)
    }
    
    @Test("Unknown IDs resolve to nil (so the runtime creates a remote proxy)")
    func unknownIDResolvesToNil() throws {
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        #expect(try system.resolve(id: 42, as: Alpha.self) == nil)
    }
    
    @Test("Storage holds actors weakly")
    func storageIsWeak() {
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        var id: XPCDistributedActorSystem.ActorID = 0
        do {
            let alpha = Alpha(actorSystem: system)
            id = alpha.id
            #expect(system.liveActorStorage.get(id) != nil)
        }
        #expect(system.liveActorStorage.get(id) == nil)
    }
}

@Suite("Remote errors")
struct RemoteErrorTests
{
    @Test("Codable errors are reconstructed with their original type")
    func reconstructsCodableError() throws {
        let original = CalculatorError.outOfRange(7)
        let data = try JSONEncoder().encode(InvocationResponse<Never>(error: original))
        let response = try JSONDecoder().decode(InvocationResponse<Never>.self, from: data)
        
        let remoteError = try #require(response.error)
        #expect(remoteError.reconstructed(as: CalculatorError.self) == original)
    }
    
    @Test("Errors of a different type aren't reconstructed as that type")
    func wrongTypeStaysWrapped() throws {
        let remoteError = RemoteError(CalculatorError.divisionByZero)
        #expect(remoteError.reconstructed(as: NotCodableError.self) == nil)
    }
    
    @Test("Codable errors are reconstructed from the type name on the wire alone")
    func reconstructsByTypeName() throws {
        let remoteError = RemoteError(CalculatorError.outOfRange(3))
        #expect(remoteError.reconstructed() as? CalculatorError == .outOfRange(3))
        #expect(RemoteError(NotCodableError(reason: "x")).reconstructed() == nil)
    }
    
    @Test("Responses keep nil values apart from missing values")
    func optionalResponseValues() throws {
        let encoder = JSONEncoder(), decoder = JSONDecoder()
        
        let nilValue = try decoder.decode(InvocationResponse<Int?>.self, from: encoder.encode(InvocationResponse<Int?>(value: nil)))
        #expect(nilValue.value != nil)
        #expect(nilValue.value! == nil)
        
        // An error response (always encoded as InvocationResponse<Never>) decoded by a caller expecting Int?
        let missingValue = try decoder.decode(InvocationResponse<Int?>.self, from: encoder.encode(InvocationResponse<Never>(error: NotCodableError(reason: "x"))))
        #expect(missingValue.value == nil)
        #expect(missingValue.error != nil)
        
        let someValue = try decoder.decode(InvocationResponse<Int?>.self, from: encoder.encode(InvocationResponse<Int?>(value: 5)))
        #expect(someValue.value! == 5)
    }
    
    @Test("Non-Codable errors still carry a description")
    func nonCodableErrorKeepsDescription() {
        let remoteError = RemoteError(NotCodableError(reason: "boom"))
        #expect(remoteError.encoded == nil)
        #expect(remoteError.description.contains("boom"))
        #expect(remoteError.errorDescription?.contains("boom") == true)
    }
}

@Suite("Invocation encoding")
struct InvocationEncodingTests
{
    @Test("Requests survive a round trip through an XPC message")
    func requestRoundTrip() throws {
        var encoder = GenericInvocationEncoder()
        try encoder.recordArgument(RemoteCallArgument(label: nil, name: "a", value: 40))
        try encoder.recordArgument(RemoteCallArgument(label: nil, name: "b", value: "two"))
        try encoder.recordGenericSubstitution([Int].self)
        try encoder.recordReturnType(Int.self)
        try encoder.recordErrorType(CalculatorError.self)
        try encoder.doneRecording()
        
        let request = InvocationRequest(actorId: 3, target: "target", invocation: encoder)
        let message = try XPCMessageWithObject(from: request)
        let decodedRequest = try message.extract(InvocationRequest.self)
        
        #expect(decodedRequest.actorId == 3)
        #expect(decodedRequest.target == "target")
        
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        var decoder = GenericInvocationDecoder(system: system, request: decodedRequest)
        #expect(try decoder.decodeNextArgument() as Int == 40)
        #expect(try decoder.decodeNextArgument() as String == "two")
        #expect(throws: GenericInvocationDecoder.Error.self) { try decoder.decodeNextArgument() as Int }
        
        let generics = try decoder.decodeGenericSubstitutions()
        #expect(generics.count == 1)
        #expect(generics.first == [Int].self)
        #expect(try decoder.decodeReturnType() == Int.self)
        #expect(try decoder.decodeErrorType() == CalculatorError.self)
    }
    
    @Test("Unknown generic substitutions throw instead of being dropped")
    func unknownGenericSubstitutionThrows() throws {
        var encoder = GenericInvocationEncoder()
        encoder.generics = ["$sNotARealMangledName"]
        let request = InvocationRequest(actorId: 1, target: "target", invocation: encoder)
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        var decoder = GenericInvocationDecoder(system: system, request: request)
        
        #expect(throws: GenericInvocationDecoder.Error.self) { try decoder.decodeGenericSubstitutions() }
    }
    
    @Test("Extracting from an XPC error object throws an XPCError")
    func extractFromErrorObject() {
        let message = XPCMessageWithObject(raw: XPC_ERROR_CONNECTION_INTERRUPTED)
        #expect(throws: XPCError.self) { try message.extract(InvocationRequest.self) }
    }
}

@Suite("Code signing requirements")
struct CodeSigningRequirementTests
{
    @Test("Same-team requirement is a valid requirement string")
    func sameTeamIsValid() throws {
        let requirement = try CodeSigningRequirement.sameTeam("ABCDE12345")
        #expect(requirement.requirement.contains("\"ABCDE12345\""))
        #expect(requirement.requirement.contains("1.2.840.113635.100.6.1.13")) // Developer ID Application
        #expect(requirement.requirement.contains("1.2.840.113635.100.6.1.12")) // Apple Development
    }
    
    @Test("Malformed custom requirements are rejected")
    func malformedRequirementThrows() {
        #expect(throws: CodeSigningRequirement.Error.self) { try CodeSigningRequirement.custom("anchor apple and ((") }
    }
}

@Suite("Pending replies")
struct PendingReplyTests
{
    @Test("Resolves when the reply arrives")
    func resolvesOnReply() async throws {
        let pending = PendingReply()
        let reply = try await pending.wait(timeout: .seconds(5)) {
            pending.resume(returning: xpc_dictionary_create(nil, nil, 0))
        }
        #expect(xpc_get_type(reply) == XPC_TYPE_DICTIONARY)
    }
    
    @Test("Fails with timedOut when no reply arrives")
    func timesOut() async {
        let pending = PendingReply()
        await #expect(throws: XPCError.self) {
            _ = try await pending.wait(timeout: .milliseconds(20)) {}
        }
        // A late reply must be ignored rather than resume twice
        pending.resume(returning: xpc_dictionary_create(nil, nil, 0))
    }
    
    @Test("Fails with CancellationError when the task is cancelled")
    func cancels() async {
        let pending = PendingReply()
        let task = Task {
            try await withTaskCancellationHandler {
                try await pending.wait(timeout: nil) {}
            } onCancel: {
                pending.resume(throwing: CancellationError())
            }
        }
        try? await Task.sleep(for: .milliseconds(20))
        task.cancel()
        await #expect(throws: CancellationError.self) { _ = try await task.value }
    }
}

@Suite("Actor system lifecycle")
struct LifecycleTests
{
    @Test("Calls without a connection fail with noConnection")
    func noConnection() async {
        let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        let remote = try? Alpha.resolve(id: 99, using: system)
        let alpha = remote!
        await #expect(throws: XPCDistributedActorSystem.ProtocolError.self) {
            _ = try await alpha.name()
        }
    }
    
    @Test("Invalidated systems don't reconnect")
    func invalidateStopsReconnecting() async {
        // A nonexistent service name: the connection is invalidated immediately by XPC.
        let system = XPCDistributedActorSystem(mode: .connectingToXPCService(serviceName: "com.example.does.not.exist"), codeSigningRequirement: nil)
        system.invalidate()
        try? await Task.sleep(for: .milliseconds(100))
        #expect(system.connectionState == .disconnected)
    }
}
