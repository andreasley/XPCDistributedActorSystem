import Testing
import Foundation
import Distributed
@testable import XPCDistributedActorSystem

// MARK: - Test actors (hosted by the "server" system, called through the "client" system)

struct Point: Codable, Equatable, Sendable {
    var x: Double
    var y: Double
}

enum MathError: Error, Codable, Equatable {
    case divisionByZero
    case negative(Int)
}

distributed actor RoundtripCalculator {
    typealias ActorSystem = XPCDistributedActorSystem
    
    private var callCount = 0
    
    distributed func add(_ a: Int, _ b: Int) -> Int {
        callCount += 1
        return a + b
    }
    
    distributed func noop() {
        callCount += 1
    }
    
    distributed func numberOfCalls() -> Int {
        callCount
    }
    
    distributed func divide(_ a: Int, by b: Int) throws(MathError) -> Int {
        guard b != 0 else { throw MathError.divisionByZero }
        return a / b
    }
    
    distributed func squareRoot(of value: Int) throws -> Double {
        guard value >= 0 else { throw MathError.negative(value) }
        return Double(value).squareRoot()
    }
    
    distributed func failWithPlainError() throws {
        struct PlainError: Error {}
        throw PlainError()
    }
    
    distributed func midpoint(_ a: Point, _ b: Point) -> Point {
        Point(x: (a.x + b.x) / 2, y: (a.y + b.y) / 2)
    }
    
    distributed func echo<T: Codable & Sendable>(_ value: T) -> T {
        value
    }
    
    distributed func optionalValue(present: Bool) -> Int? {
        present ? 1 : nil
    }
    
    distributed func joined(_ values: [String], separator: String) -> String {
        values.joined(separator: separator)
    }
    
    distributed func sleep(for duration: Duration) async {
        try? await Task.sleep(for: duration)
    }
}

/// Hands out references to other distributed actors.
distributed actor RoundtripRegistry {
    typealias ActorSystem = XPCDistributedActorSystem
    
    private let calculator: RoundtripCalculator
    
    init(calculator: RoundtripCalculator, actorSystem: ActorSystem) {
        self.calculator = calculator
        self.actorSystem = actorSystem
    }
    
    distributed func theCalculator() -> RoundtripCalculator {
        calculator
    }
}

// MARK: - Test harness

/// A server system with an anonymous listener and a client system connected to it, all in-process.
/// Mirrors the daemon/service setup, minus launchd.
final class Loopback: Sendable {
    let server: XPCDistributedActorSystem
    let listener: XPCAnonymousListener
    let client: XPCDistributedActorSystem
    
    init(requestTimeout: Duration? = .seconds(10)) {
        server = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
        listener = XPCAnonymousListener(actorSystem: server)
        client = XPCDistributedActorSystem(mode: .connectingToEndpoint(listener.endpoint), codeSigningRequirement: nil, requestTimeout: requestTimeout)
    }
    
    /// Creates an additional client connected to the same server.
    func makeClient() -> XPCDistributedActorSystem {
        XPCDistributedActorSystem(mode: .connectingToEndpoint(listener.endpoint), codeSigningRequirement: nil, requestTimeout: .seconds(10))
    }
    
    func tearDown() {
        client.invalidate()
        server.invalidate()
    }
}

@Suite("Roundtrip over XPC", .serialized)
struct RoundtripTests
{
    @Test("Call with arguments and return value")
    func addition() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.add(40, 2) == 42)
        #expect(try await remote.add(-5, 5) == 0)
    }
    
    @Test("Void call reaches the actor")
    func voidCall() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        try await remote.noop()
        try await remote.noop()
        #expect(try await remote.numberOfCalls() == 2)
    }
    
    @Test("Typed throws arrive as the original error type")
    func typedThrows() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.divide(10, by: 2) == 5)
        
        do {
            _ = try await remote.divide(1, by: 0)
            Issue.record("Expected an error")
        } catch let error as MathError {
            #expect(error == .divisionByZero)
        } catch {
            Issue.record("Expected MathError, got \(type(of: error)): \(error)")
        }
    }
    
    @Test("Untyped throws of a Codable error also arrive as the original error type")
    func untypedCodableThrows() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        do {
            _ = try await remote.squareRoot(of: -4)
            Issue.record("Expected an error")
        } catch let error as MathError {
            #expect(error == .negative(-4))
        } catch {
            Issue.record("Expected MathError, got \(type(of: error)): \(error)")
        }
    }
    
    @Test("Non-Codable errors arrive as RemoteError with a description")
    func plainErrorThrows() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        await #expect(throws: RemoteError.self) {
            try await remote.failWithPlainError()
        }
    }
    
    @Test("Codable structs and arrays as arguments and return values")
    func codableValues() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.midpoint(Point(x: 0, y: 0), Point(x: 2, y: 4)) == Point(x: 1, y: 2))
        #expect(try await remote.joined(["a", "b", "c"], separator: "-") == "a-b-c")
    }
    
    @Test("Generic functions carry their substitutions across")
    func generics() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.echo(7) == 7)
        #expect(try await remote.echo("seven") == "seven")
        #expect(try await remote.echo([Point(x: 1, y: 1)]) == [Point(x: 1, y: 1)])
        #expect(try await remote.echo(Optional<Int>.none) == nil)
    }
    
    @Test("Optional return values distinguish nil from a missing value")
    func optionalReturnValues() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.optionalValue(present: true) == 1)
        #expect(try await remote.optionalValue(present: false) == nil)
    }
    
    @Test("Distributed actor references can be returned and used")
    func actorReferenceAsReturnValue() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let calculator = RoundtripCalculator(actorSystem: loopback.server)
        let registry = RoundtripRegistry(calculator: calculator, actorSystem: loopback.server)
        let remoteRegistry = try RoundtripRegistry.resolve(id: registry.id, using: loopback.client)
        
        let remoteCalculator = try await remoteRegistry.theCalculator()
        #expect(remoteCalculator.id == calculator.id)
        #expect(try await remoteCalculator.add(1, 2) == 3)
    }
    
    @Test("Many concurrent calls all get the right answer")
    func concurrentCalls() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        let results = try await withThrowingTaskGroup(of: (Int, Int).self) { group in
            for i in 0..<200 {
                group.addTask { (i, try await remote.add(i, i)) }
            }
            var results: [Int: Int] = [:]
            for try await (i, result) in group {
                results[i] = result
            }
            return results
        }
        
        #expect(results.count == 200)
        for (i, result) in results {
            #expect(result == i * 2)
        }
        #expect(try await remote.numberOfCalls() == 200)
    }
    
    @Test("Several clients can talk to the same server")
    func multipleClients() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        
        let secondClient = loopback.makeClient()
        defer { secondClient.invalidate() }
        
        let viaFirst = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        let viaSecond = try RoundtripCalculator.resolve(id: hosted.id, using: secondClient)
        
        #expect(try await viaFirst.add(1, 1) == 2)
        #expect(try await viaSecond.add(2, 2) == 4)
        // The first client still works after the second one connected (it used to get kicked out)
        #expect(try await viaFirst.add(3, 3) == 6)
        #expect(try await hosted.numberOfCalls() == 3)
    }
    
    @Test("Calling an actor that doesn't exist on the server fails cleanly")
    func unknownActor() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let remote = try RoundtripCalculator.resolve(id: 12345, using: loopback.client)
        
        await #expect(throws: RemoteError.self) {
            _ = try await remote.add(1, 1)
        }
    }
    
    @Test("Requests time out")
    func timeout() async throws {
        let loopback = Loopback(requestTimeout: .milliseconds(100))
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        do {
            try await remote.sleep(for: .seconds(5))
            Issue.record("Expected a timeout")
        } catch let error as XPCError {
            #expect(error.category == .timedOut)
        }
    }
    
    @Test("Cancelling the calling task stops the wait")
    func cancellation() async throws {
        let loopback = Loopback(requestTimeout: nil)
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        let task = Task {
            try await remote.sleep(for: .seconds(5))
        }
        try await Task.sleep(for: .milliseconds(50))
        task.cancel()
        
        await #expect(throws: CancellationError.self) {
            try await task.value
        }
    }
    
    @Test("Calls fail after the client is invalidated")
    func callAfterInvalidate() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        #expect(try await remote.add(1, 1) == 2)
        loopback.client.invalidate()
        
        await #expect(throws: XPCDistributedActorSystem.ProtocolError.self) {
            _ = try await remote.add(1, 1)
        }
    }
    
    @Test("Server drops a client's connection when the client goes away")
    func serverForgetsDisconnectedClients() async throws {
        let loopback = Loopback()
        defer { loopback.tearDown() }
        let hosted = RoundtripCalculator(actorSystem: loopback.server)
        let remote = try RoundtripCalculator.resolve(id: hosted.id, using: loopback.client)
        
        _ = try await remote.add(1, 1) // Make sure the server has accepted the connection
        #expect(loopback.server.incomingConnections.withLock { $0.count } == 1)
        
        loopback.client.invalidate()
        
        // Invalidation is delivered asynchronously by XPC
        for _ in 0..<100 where loopback.server.incomingConnections.withLock({ $0.count }) > 0 {
            try await Task.sleep(for: .milliseconds(10))
        }
        #expect(loopback.server.incomingConnections.withLock { $0.count } == 0)
    }
}
